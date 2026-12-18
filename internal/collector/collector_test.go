package collector

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/valorjj/llm-gateway/internal/backend"
	"github.com/valorjj/llm-gateway/internal/redistest"
	"github.com/valorjj/llm-gateway/internal/slots"
)

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type result struct{ name, res string }

// harness runs a Collector over one backend with a manual tick.
type harness struct {
	c       *Collector
	reg     *prometheus.Registry
	logs    *syncBuf
	tick    chan time.Time
	results chan result
	cancel  context.CancelFunc
	done    chan struct{}
}

func newHarness(t *testing.T, b backend.Backend, timeout time.Duration, client *http.Client) (*harness, string) {
	t.Helper()
	rdb, prefix := redistest.New(t)
	h := &harness{reg: prometheus.NewRegistry(), logs: &syncBuf{}, tick: make(chan time.Time), results: make(chan result, 16), done: make(chan struct{})}
	c, err := New(Options{
		Backends: []backend.Backend{b}, Redis: rdb, Prefix: prefix, Interval: time.Second, Timeout: timeout,
		Registerer: h.reg, Logger: slog.New(slog.NewJSONHandler(h.logs, nil)), Client: client,
		Tick:    func(time.Duration) (<-chan time.Time, func()) { return h.tick, func() {} },
		Observe: func(n, r string) { h.results <- result{n, r} },
	})
	if err != nil {
		t.Fatal(err)
	}
	h.c = c
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	go func() { c.Run(ctx); close(h.done) }()
	t.Cleanup(func() { cancel(); <-h.done })
	return h, prefix
}

// next waits for the next scrape result (Run scrapes once at start, then per tick).
func (h *harness) next(t *testing.T) result {
	t.Helper()
	select {
	case r := <-h.results:
		return r
	case <-time.After(10 * time.Second):
		t.Fatal("no scrape result")
		return result{}
	}
}

func serve(t *testing.T, h http.HandlerFunc) backend.Backend {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return backend.Backend{Name: "mock-a", URL: srv.URL, Model: "m", Tier: 1, MaxConcurrency: 4}
}

const goodBody = "vllm:num_requests_waiting{model_name=\"m\"} 3\nvllm:kv_cache_usage_perc{model_name=\"m\"} 0.5\n"

func count(t *testing.T, h *harness, res string) float64 {
	t.Helper()
	return testutil.ToFloat64(h.c.scrapes.WithLabelValues("mock-a", res))
}

func TestCollectorWritesSnapshot(t *testing.T) {
	b := serve(t, func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, goodBody) })
	h, prefix := newHarness(t, b, 500*time.Millisecond, nil)
	if r := h.next(t); r.res != "ok" {
		t.Fatalf("result = %v", r)
	}
	rdb := h.c.o.Redis
	m, err := rdb.HGetAll(context.Background(), slots.LoadKey(prefix, "mock-a")).Result()
	if err != nil {
		t.Fatal(err)
	}
	if m[slots.LoadFieldWaiting] != "3" || m[slots.LoadFieldKV] != "0.5" || m[slots.LoadFieldMaxAge] != "3000" || m[slots.LoadFieldUsed] != "0" || m[slots.LoadFieldAt] == "" {
		t.Fatalf("hash = %v", m)
	}
	if ttl := rdb.PTTL(context.Background(), slots.LoadKey(prefix, "mock-a")).Val(); ttl <= 0 || ttl > 3*time.Second {
		t.Fatalf("ttl = %v", ttl)
	}
	if got := testutil.ToFloat64(h.c.load.WithLabelValues("mock-a", "waiting")); got != 3 {
		t.Fatalf("waiting gauge = %v", got)
	}
	if got := testutil.ToFloat64(h.c.load.WithLabelValues("mock-a", "kv")); got != 0.5 {
		t.Fatalf("kv gauge = %v", got)
	}
	if count(t, h, "ok") != 1 {
		t.Fatal("ok count")
	}
	h.tick <- time.Time{}
	if r := h.next(t); r.res != "ok" || count(t, h, "ok") != 2 {
		t.Fatalf("second scrape: %v", r)
	}
}

func TestCollectorDoesNotWriteOnFailure(t *testing.T) {
	release := make(chan struct{})
	tests := []struct {
		name    string
		handler http.HandlerFunc
		timeout time.Duration
		want    string
	}{
		{"http 500", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }, 500 * time.Millisecond, "error"},
		{"slow", func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-release:
			}
		}, 50 * time.Millisecond, "error"},
		{"no metric", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "other 1\n") }, 500 * time.Millisecond, "missing"},
		{"kv only", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "vllm:kv_cache_usage_perc 0.1\n") }, 500 * time.Millisecond, "missing"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := serve(t, tc.handler)
			h, prefix := newHarness(t, b, tc.timeout, nil)
			if r := h.next(t); r.res != tc.want {
				t.Fatalf("result = %v, want %s", r, tc.want)
			}
			if n := h.c.o.Redis.Exists(context.Background(), slots.LoadKey(prefix, "mock-a")).Val(); n != 0 {
				t.Fatal("load key written")
			}
			if count(t, h, tc.want) != 1 || count(t, h, "ok") != 0 {
				t.Fatal("counts")
			}
			if tc.name == "slow" {
				close(release)
			}
		})
	}
}

func TestNewValidation(t *testing.T) {
	rdb, prefix := redistest.New(t)
	mk := func(iv, to time.Duration, mi string) error {
		_, err := New(Options{
			Backends: []backend.Backend{{Name: "a", URL: "http://x", Model: "m", Tier: 1, MaxConcurrency: 1, MetricsInterval: mi}},
			Redis:    rdb, Prefix: prefix, Interval: iv, Timeout: to,
			Registerer: prometheus.NewRegistry(), Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		})
		return err
	}
	if err := mk(500*time.Millisecond, 0, ""); err != nil {
		t.Fatalf("default: %v", err)
	}
	if err := mk(500*time.Millisecond, 0, "5s"); err != nil {
		t.Fatalf("override: %v", err)
	}
	for name, err := range map[string]error{
		"interval < 100ms":    mk(50*time.Millisecond, 0, ""),
		"timeout >= interval": mk(time.Second, time.Second, ""),
		"override < 100ms":    mk(time.Second, 0, "10ms"),
		"timeout >= override": mk(time.Minute, 500*time.Millisecond, "400ms"),
	} {
		if err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// TestNoSecretLeak: the backend URL host and the served model name must not
// appear in any log line or in /metrics output, whatever goes wrong.
func TestNoSecretLeak(t *testing.T) {
	const secretHost, secretModel = "SECRET-HOST-1", "SECRET-MODEL-1"
	var mode struct {
		sync.Mutex
		v string
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mode.Lock()
		v := mode.v
		mode.Unlock()
		switch v {
		case "500":
			w.WriteHeader(500)
			io.WriteString(w, "boom "+secretHost+" "+secretModel)
		case "broken":
			io.WriteString(w, "vllm:num_requests_waiting{model_name=\""+secretModel+"\"} abc\nvllm:kv_cache_usage_perc{model_name=\""+secretModel+"\"} ???\n")
		}
	}))
	defer srv.Close()
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := dead.Addr().String()
	dead.Close() // connection refused from now on

	target := srv.Listener.Addr().String()
	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, n, _ string) (net.Conn, error) {
		mode.Lock()
		v := mode.v
		mode.Unlock()
		a := target
		if v == "refused" {
			a = deadAddr
		}
		return (&net.Dialer{}).DialContext(ctx, n, a)
	}}}
	b := backend.Backend{Name: "mock-a", URL: "http://" + secretHost + ":8000", Model: secretModel, Tier: 1, MaxConcurrency: 4}
	h, _ := newHarness(t, b, 500*time.Millisecond, client)
	for i, m := range []string{"refused", "500", "broken"} {
		mode.Lock()
		mode.v = m
		mode.Unlock()
		if i > 0 {
			h.tick <- time.Time{}
		}
		if r := h.next(t); r.res == "ok" {
			t.Fatalf("%s: unexpected ok", m)
		}
	}
	rec := httptest.NewRecorder()
	promhttp.HandlerFor(h.reg, promhttp.HandlerOpts{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	var out bytes.Buffer
	out.Write(rec.Body.Bytes())
	for _, s := range []struct{ what, text string }{{"logs", h.logs.String()}, {"/metrics", out.String()}} {
		for _, secret := range []string{secretHost, secretModel, "secret-host", "secret-model"} {
			if strings.Contains(strings.ToLower(s.text), strings.ToLower(secret)) {
				t.Errorf("%s contain %q:\n%s", s.what, secret, s.text)
			}
		}
	}
	if !strings.Contains(h.logs.String(), "scrape failed") || !strings.Contains(out.String(), "llmgw_collector_scrapes_total") {
		t.Fatal("leak test saw no logs or metrics, so it proves nothing")
	}
}
