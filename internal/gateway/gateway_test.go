package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"github.com/valorjj/llm-gateway/internal/openai"
	"github.com/valorjj/llm-gateway/internal/queue"
	"github.com/valorjj/llm-gateway/internal/redistest"
	"github.com/valorjj/llm-gateway/internal/reply"
)

const testModel = "pub-model"

type env struct {
	t      *testing.T
	rdb    *redis.Client // helper client (worker side, assertions)
	gwRdb  *redis.Client // the gateway's own client, so tests can close it
	prefix string
	q      *queue.Queue
	g      *Gateway
	disp   *reply.Dispatcher
	reg    *prometheus.Registry
	srv    *httptest.Server
	msrv   *httptest.Server // metrics listener
	cfg    Config
}

type envOpt func(*Config)

func newEnv(t *testing.T, startDisp bool, opts ...envOpt) *env {
	t.Helper()
	rdb, prefix := redistest.New(t)
	cfg := Config{PodName: "gw-test", ModelName: testModel, MaxQueue: 100, RequestTimeout: 5 * time.Second, MaxBodyBytes: 4096}
	for _, o := range opts {
		o(&cfg)
	}
	cfg.KeyPrefix = prefix
	gwRdb := redis.NewClient(&redis.Options{
		Addr:     rdb.Options().Addr,
		PoolSize: 8,
		OnConnect: func(ctx context.Context, cn *redis.Conn) error {
			return cn.ClientSetName(ctx, "llmgw-gw-test").Err()
		},
	})
	t.Cleanup(func() { gwRdb.Close() }) //nolint:errcheck // double close is fine in tests
	cfg.Redis = gwRdb
	reg := prometheus.NewRegistry()
	disp := reply.NewDispatcher(gwRdb, prefix, cfg.PodName, reg)
	q := queue.New(gwRdb, prefix)
	g := New(cfg, q, disp, reg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	e := &env{t: t, rdb: rdb, gwRdb: gwRdb, prefix: prefix, q: queue.New(rdb, prefix), g: g, disp: disp, reg: reg, cfg: cfg}
	if err := e.q.EnsureGroup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if startDisp {
		e.startDispatcher()
	}
	e.srv = httptest.NewServer(g.Handler())
	t.Cleanup(e.srv.Close)
	e.msrv = httptest.NewServer(g.MetricsHandler())
	t.Cleanup(e.msrv.Close)
	return e
}

func (e *env) startDispatcher() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = e.disp.Run(ctx); close(done) }()
	e.t.Cleanup(func() { cancel(); <-done })
	redistest.Eventually(e.t, e.disp.Ready, 2*time.Second)
}

// fakeWorker reads jobs and answers each with h. n goroutines run until cleanup.
func (e *env) fakeWorker(n int, h func(queue.Job) reply.Reply) *[]queue.Job {
	var mu sync.Mutex
	var seen []queue.Job
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for ctx.Err() == nil {
				d, err := e.q.Read(ctx, fmt.Sprintf("w%d", i), 100*time.Millisecond)
				if err != nil || d == nil {
					continue
				}
				mu.Lock()
				seen = append(seen, d.Job)
				mu.Unlock()
				r := h(d.Job)
				r.ID = d.Job.ID
				if err := reply.Push(context.Background(), e.rdb, e.prefix, d.Job.ReplyTo, r, time.Minute); err != nil {
					e.t.Errorf("push: %v", err)
				}
				_ = e.q.Done(context.Background(), d)
			}
		}(i)
	}
	e.t.Cleanup(func() { cancel(); wg.Wait() })
	return &seen
}

func okReply(j queue.Job) reply.Reply {
	var req openai.ChatRequest
	_ = json.Unmarshal(j.Body, &req)
	content := ""
	if len(req.Messages) > 0 {
		content = req.Messages[0].Content
	}
	b, _ := json.Marshal(map[string]any{
		"id": "chatcmpl-1", "object": "chat.completion", "model": "backend-model", "echo_job": j.ID,
		"choices": []map[string]any{{"index": 0, "message": map[string]string{"role": "assistant", "content": content}}},
	})
	return reply.Reply{Status: 200, Body: b, Backend: "mock-a", Attempts: 1}
}

func chatBody(content string) string {
	return fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}]}`, testModel, content)
}

func (e *env) post(body string, hdr map[string]string) (*http.Response, []byte) {
	e.t.Helper()
	req, _ := http.NewRequest("POST", e.srv.URL+"/v1/chat/completions", strings.NewReader(body))
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, b
}

func errType(t *testing.T, b []byte) string {
	t.Helper()
	var eb openai.ErrorBody
	if err := json.Unmarshal(b, &eb); err != nil {
		t.Fatalf("not an error body: %s", b)
	}
	return eb.Error.Type
}

func metric(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	fams, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fams {
		if f.GetName() != name {
			continue
		}
	next:
		for _, m := range f.GetMetric() {
			for _, lp := range m.GetLabel() {
				if want, ok := labels[lp.GetName()]; ok && want != lp.GetValue() {
					continue next
				}
			}
			switch {
			case m.Counter != nil:
				return m.Counter.GetValue()
			case m.Gauge != nil:
				return m.Gauge.GetValue()
			case m.Histogram != nil:
				return float64(m.Histogram.GetSampleCount())
			}
		}
	}
	return 0
}

func TestOK(t *testing.T) {
	e := newEnv(t, true)
	jobs := e.fakeWorker(1, okReply)
	before := time.Now()
	resp, body := e.post(chatBody("hi"), map[string]string{"X-Request-Id": "client-1"})
	if resp.StatusCode != 200 {
		t.Fatalf("status %d: %s", resp.StatusCode, body)
	}
	var out map[string]json.RawMessage
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatal(err)
	}
	if string(out["model"]) != `"`+testModel+`"` {
		t.Fatalf("model = %s", out["model"])
	}
	if _, ok := out["echo_job"]; !ok {
		t.Fatalf("other fields must survive: %s", body)
	}
	if got := resp.Header.Get("X-Request-Id"); got != "client-1" {
		t.Fatalf("X-Request-Id = %q", got)
	}
	if resp.Header.Get("X-LLMGW-Backend") != "mock-a" || resp.Header.Get("X-LLMGW-Attempts") != "1" {
		t.Fatalf("headers: %v", resp.Header)
	}
	if len(*jobs) != 1 {
		t.Fatalf("jobs = %d", len(*jobs))
	}
	j := (*jobs)[0]
	if !regexp.MustCompile(`^[0-9a-f]{32}$`).MatchString(j.ID) {
		t.Fatalf("job id %q", j.ID)
	}
	if j.ReplyTo != "gw-test" {
		t.Fatalf("reply_to %q", j.ReplyTo)
	}
	want := before.Add(5 * time.Second).UnixMilli()
	if d := j.DeadlineMS - want; d < -1000 || d > 1000 {
		t.Fatalf("deadline off by %dms", d)
	}
	if string(j.Body) != chatBody("hi") {
		t.Fatalf("body not passed through: %s", j.Body)
	}
	if v := metric(t, e.reg, "llmgw_gateway_requests_total", map[string]string{"code": "200"}); v != 1 {
		t.Fatalf("requests_total{200} = %v", v)
	}
}

func TestRequestIDDefaultsToJobID(t *testing.T) {
	e := newEnv(t, true)
	jobs := e.fakeWorker(1, okReply)
	resp, _ := e.post(chatBody("hi"), nil)
	if resp.StatusCode != 200 || resp.Header.Get("X-Request-Id") != (*jobs)[0].ID {
		t.Fatalf("status %d, X-Request-Id %q", resp.StatusCode, resp.Header.Get("X-Request-Id"))
	}
}

func TestClientErrors(t *testing.T) {
	e := newEnv(t, true)
	tests := []struct {
		name, body string
		status     int
		typ        string
	}{
		{"bad json", `{`, 400, "invalid_request_error"},
		{"no messages", `{"model":"` + testModel + `"}`, 400, "invalid_request_error"},
		{"unknown model", `{"model":"other","messages":[{"role":"user","content":"x"}]}`, 404, "model_not_found"},
		{"too large", chatBody(strings.Repeat("x", 5000)), 413, "invalid_request_error"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp, b := e.post(tc.body, nil)
			if resp.StatusCode != tc.status || errType(t, b) != tc.typ {
				t.Fatalf("got %d %s, want %d %s", resp.StatusCode, b, tc.status, tc.typ)
			}
		})
	}
	if n, _ := e.rdb.XLen(context.Background(), e.prefix+"jobs").Result(); n != 0 {
		t.Fatalf("rejected requests must not be queued, XLEN=%d", n)
	}
}

func TestQueueFull429(t *testing.T) {
	e := newEnv(t, true, func(c *Config) { c.MaxQueue = 3 })
	for i := 0; i < 3; i++ {
		if err := e.q.Enqueue(context.Background(), queue.Job{ID: fmt.Sprint("pre", i), ReplyTo: "x", Body: []byte(`{}`)}); err != nil {
			t.Fatal(err)
		}
	}
	resp, b := e.post(chatBody("hi"), nil)
	if resp.StatusCode != 429 || resp.Header.Get("Retry-After") != "1" || errType(t, b) != "queue_full" {
		t.Fatalf("got %d %v %s", resp.StatusCode, resp.Header, b)
	}
	if v := metric(t, e.reg, "llmgw_gateway_queue_rejected_total", nil); v != 1 {
		t.Fatalf("rejected = %v", v)
	}
	if n, _ := e.rdb.XLen(context.Background(), e.prefix+"jobs").Result(); n != 3 {
		t.Fatalf("429 must not enqueue, XLEN=%d", n)
	}
}

func TestBackendReplies(t *testing.T) {
	tests := []struct {
		name   string
		rep    reply.Reply
		status int
		typ    string // "" = body is passed through verbatim
		body   string
	}{
		{"backend 4xx passthrough", reply.Reply{Status: 422, Body: []byte(`{"error":{"message":"bad","type":"backend_says"}}`), Backend: "mock-a", Attempts: 1}, 422, "backend_says", `{"error":{"message":"bad","type":"backend_says"}}`},
		{"502 from worker", reply.Reply{Status: 502, Body: []byte(`{"error":{"message":"all failed","type":"upstream_unavailable"}}`), Attempts: 3}, 502, "upstream_unavailable", ""},
		{"502 without body", reply.Reply{Status: 502}, 502, "upstream_unavailable", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, true)
			e.fakeWorker(1, func(queue.Job) reply.Reply { return tc.rep })
			resp, b := e.post(chatBody("hi"), nil)
			if resp.StatusCode != tc.status || errType(t, b) != tc.typ {
				t.Fatalf("got %d %s", resp.StatusCode, b)
			}
			if tc.body != "" && string(b) != tc.body {
				t.Fatalf("body changed: %s", b)
			}
			if tc.rep.Attempts > 0 && resp.Header.Get("X-LLMGW-Attempts") != fmt.Sprint(tc.rep.Attempts) {
				t.Fatalf("attempts header %q", resp.Header.Get("X-LLMGW-Attempts"))
			}
		})
	}
}

func TestTimeout504(t *testing.T) {
	e := newEnv(t, true, func(c *Config) { c.RequestTimeout = 200 * time.Millisecond })
	start := time.Now()
	resp, b := e.post(chatBody("hi"), nil)
	if resp.StatusCode != 504 || errType(t, b) != "timeout" {
		t.Fatalf("got %d %s", resp.StatusCode, b)
	}
	if d := time.Since(start); d < 200*time.Millisecond || d > 2*time.Second {
		t.Fatalf("took %v", d)
	}
}

func TestRedisDown503(t *testing.T) {
	e := newEnv(t, true)
	if err := e.gwRdb.Close(); err != nil {
		t.Fatal(err)
	}
	resp, b := e.post(chatBody("hi"), nil)
	if resp.StatusCode != 503 || errType(t, b) != "service_unavailable" {
		t.Fatalf("got %d %s", resp.StatusCode, b)
	}
}

func TestSameRequestIDNoMixup(t *testing.T) {
	e := newEnv(t, true)
	jobs := e.fakeWorker(2, okReply)
	var wg sync.WaitGroup
	for _, c := range []string{"alpha", "beta"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, b := e.post(chatBody(c), map[string]string{"X-Request-Id": "same"})
			var out struct {
				Choices []struct{ Message struct{ Content string } }
			}
			if err := json.Unmarshal(b, &out); err != nil || resp.StatusCode != 200 || out.Choices[0].Message.Content != c {
				t.Errorf("%s: got %d %s", c, resp.StatusCode, b)
			}
			if resp.Header.Get("X-Request-Id") != "same" {
				t.Errorf("echo = %q", resp.Header.Get("X-Request-Id"))
			}
		}()
	}
	wg.Wait()
	if len(*jobs) != 2 || (*jobs)[0].ID == (*jobs)[1].ID {
		t.Fatalf("expected 2 distinct job ids: %v", *jobs)
	}
}

func TestClientDisconnectBecomesOrphan(t *testing.T) {
	e := newEnv(t, true)
	got := make(chan queue.Job, 1)
	release := make(chan struct{})
	e.fakeWorker(1, func(j queue.Job) reply.Reply {
		got <- j
		<-release
		return okReply(j)
	})
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "POST", e.srv.URL+"/v1/chat/completions", strings.NewReader(chatBody("hi")))
	errc := make(chan error, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
		}
		errc <- err
	}()
	<-got
	cancel()
	<-errc
	redistest.Eventually(t, func() bool { return metric(t, e.reg, "llmgw_gateway_inflight", nil) == 0 }, 2*time.Second)
	close(release)
	redistest.Eventually(t, func() bool {
		return metric(t, e.reg, "llmgw_gateway_orphan_replies_total", nil) == 1
	}, 3*time.Second)
	redistest.Eventually(t, func() bool {
		return metric(t, e.reg, "llmgw_gateway_requests_total", map[string]string{"code": "499"}) == 1
	}, 2*time.Second)
}

func TestConnectionsStayFixed(t *testing.T) {
	e := newEnv(t, true, func(c *Config) { c.MaxQueue = 1000 })
	e.fakeWorker(8, func(j queue.Job) reply.Reply {
		time.Sleep(20 * time.Millisecond) // keep requests overlapping
		return okReply(j)
	})
	var maxConns atomic.Int64
	stop := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		for {
			select {
			case <-stop:
				return
			default:
			}
			s, err := e.rdb.ClientList(context.Background()).Result()
			if err == nil {
				if n := int64(strings.Count(s, "name=llmgw-gw-test")); n > maxConns.Load() {
					maxConns.Store(n)
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	client := &http.Client{Transport: &http.Transport{MaxConnsPerHost: 200}}
	defer client.CloseIdleConnections()
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := fmt.Sprintf("req-%d", i)
			resp, err := client.Post(e.srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(chatBody(c)))
			if err != nil {
				t.Errorf("%s: %v", c, err)
				return
			}
			defer resp.Body.Close()
			b, _ := io.ReadAll(resp.Body)
			var out struct {
				Choices []struct{ Message struct{ Content string } }
			}
			if err := json.Unmarshal(b, &out); err != nil || resp.StatusCode != 200 || out.Choices[0].Message.Content != c {
				t.Errorf("%s: got %d %s", c, resp.StatusCode, b)
			}
		}()
	}
	wg.Wait()
	close(stop)
	<-sampled
	// Pool size 8 includes the connection the dispatcher's BLPOP holds.
	if got := maxConns.Load(); got < 1 || got > 8+1 {
		t.Fatalf("max gateway connections = %d, want 1..9", got)
	}
	t.Logf("max gateway connections during 200 concurrent requests: %d (pool 8)", maxConns.Load())
}

func (e *env) status(path string) int {
	e.t.Helper()
	resp, err := http.Get(e.srv.URL + path)
	if err != nil {
		e.t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func TestReadyz(t *testing.T) {
	e := newEnv(t, false)
	if c := e.status("/readyz"); c != 503 {
		t.Fatalf("before dispatcher: %d", c)
	}
	if c := e.status("/healthz"); c != 200 {
		t.Fatalf("healthz: %d", c)
	}
	e.startDispatcher()
	if c := e.status("/readyz"); c != 200 {
		t.Fatalf("after dispatcher: %d", c)
	}
	_ = e.gwRdb.Close() // Redis unreachable for the gateway: still ready (§10)
	if c := e.status("/readyz"); c != 200 {
		t.Fatalf("redis down: %d", c)
	}
	e.g.BeginDrain()
	if c := e.status("/readyz"); c != 503 {
		t.Fatalf("draining: %d", c)
	}
}

func TestModelsAndMetrics(t *testing.T) {
	e := newEnv(t, true)
	resp, err := http.Get(e.srv.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !bytes.Contains(b, []byte(`"id":"`+testModel+`"`)) {
		t.Fatalf("models: %s", b)
	}
	e.post(`{`, nil)
	resp, err = http.Get(e.srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 404 {
		t.Fatalf("API listener /metrics: %d, want 404", resp.StatusCode)
	}
	resp, err = http.Get(e.msrv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("metrics listener /metrics: %d, want 200", resp.StatusCode)
	}
	b, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	for _, n := range []string{"llmgw_gateway_requests_total{code=\"400\"} 1", "llmgw_gateway_inflight", "llmgw_gateway_orphan_replies_total", "llmgw_gateway_queue_rejected_total"} {
		if !bytes.Contains(b, []byte(n)) {
			t.Errorf("metrics missing %s", n)
		}
	}
}

func TestServeShutdownOrder(t *testing.T) {
	e := newEnv(t, false)
	e.fakeWorker(1, func(j queue.Job) reply.Reply {
		time.Sleep(300 * time.Millisecond)
		return okReply(j)
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	mln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	base := "http://" + ln.Addr().String()
	mbase := "http://" + mln.Addr().String()
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- e.g.Serve(ctx, ln, mln, 500*time.Millisecond, 5*time.Second) }()
	redistest.Eventually(t, func() bool {
		r, err := http.Get(base + "/readyz")
		if err != nil {
			return false
		}
		r.Body.Close()
		return r.StatusCode == 200
	}, 2*time.Second)

	// A request in flight when SIGTERM arrives, and one that arrives during SHUTDOWN_DELAY.
	results := make(chan int, 2)
	post := func() {
		r, err := http.Post(base+"/v1/chat/completions", "application/json", strings.NewReader(chatBody("hi")))
		if err != nil {
			results <- -1
			return
		}
		r.Body.Close()
		results <- r.StatusCode
	}
	go post()
	time.Sleep(100 * time.Millisecond) // let it reach the worker; only ordering matters here
	cancel()
	redistest.Eventually(t, func() bool {
		r, err := http.Get(base + "/readyz")
		if err != nil {
			return false
		}
		r.Body.Close()
		return r.StatusCode == 503
	}, 2*time.Second)
	go post()
	for i := 0; i < 2; i++ {
		if c := <-results; c != 200 {
			t.Fatalf("request during drain: status %d", c)
		}
	}
	select {
	case err := <-served:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return")
	}
	if e.disp.Ready() {
		t.Fatal("dispatcher still running after Serve returned")
	}
	if _, err := http.Get(base + "/healthz"); err == nil {
		t.Fatal("server still accepting after Serve returned")
	}
	if _, err := http.Get(mbase + "/metrics"); err == nil {
		t.Fatal("metrics server still accepting after Serve returned")
	}
}

func scrape(t *testing.T, e *env) (string, time.Duration) {
	t.Helper()
	start := time.Now()
	resp, err := http.Get(e.msrv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return string(b), time.Since(start)
}

func TestQueueAndPoolMetrics(t *testing.T) {
	e := newEnv(t, true)
	e.reg.MustRegister(NewRedisPoolCollector(e.gwRdb))
	if err := e.q.Enqueue(context.Background(), queue.Job{ID: "x", ReplyTo: "p", DeadlineMS: 1, EnqueuedMS: 1, Body: []byte("{}")}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.q.Read(context.Background(), "w", time.Second); err != nil {
		t.Fatal(err)
	}
	if err := e.q.Enqueue(context.Background(), queue.Job{ID: "y", ReplyTo: "p", DeadlineMS: 1, EnqueuedMS: 1, Body: []byte("{}")}); err != nil {
		t.Fatal(err)
	}
	e.post(`{`, nil)
	out, _ := scrape(t, e)
	for _, n := range []string{
		"llmgw_queue_lag 1", "llmgw_queue_pending 1",
		"llmgw_gateway_redis_pool_hits_total", "llmgw_gateway_redis_pool_misses_total", "llmgw_gateway_redis_pool_timeouts_total",
		"llmgw_gateway_redis_pool_total_conns", "llmgw_gateway_redis_pool_idle_conns",
		`le="3"`, `le="4"`, `le="6"`, `le="8"`,
	} {
		if !strings.Contains(out, n) {
			t.Errorf("metrics missing %s", n)
		}
	}
}

func TestQueueGaugesOmittedWhenRedisDown(t *testing.T) {
	e := newEnv(t, true)
	_ = e.gwRdb.Close()
	scrape(t, e) // the failure is counted during this scrape and visible in the next
	out, took := scrape(t, e)
	if strings.Contains(out, "llmgw_queue_lag ") || strings.Contains(out, "llmgw_queue_pending ") {
		t.Error("queue gauges should be omitted when Redis is unreachable")
	}
	// Gather runs collectors concurrently, so the count seen is 1 or 2 here; 0 is the bug.
	if !regexp.MustCompile(`llmgw_queue_stats_errors_total [12]\n`).MatchString(out) {
		t.Errorf("error counter not incremented:\n%s", out)
	}
	if took > 1500*time.Millisecond {
		t.Errorf("scrape took %v", took)
	}
}

func TestClientDeadlineHeader(t *testing.T) {
	fixed := time.UnixMilli(1_700_000_000_000)
	tests := []struct {
		name   string
		header *string
		wantMS int64 // job DeadlineMS - start, in ms
		yes    float64
		ignore float64
	}{
		{"absent", nil, 60000, 0, 0},
		{"3000", ptr("3000"), 3000, 1, 0},
		{"zero", ptr("0"), 60000, 0, 1},
		{"negative", ptr("-5"), 60000, 0, 1},
		{"not a number", ptr("abc"), 60000, 0, 1},
		{"above limit", ptr("999999"), 60000, 0, 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, true, func(c *Config) { c.RequestTimeout = 60 * time.Second })
			e.g.now = func() time.Time { return fixed }
			seen := e.fakeWorker(1, okReply)
			hdr := map[string]string{}
			if tc.header != nil {
				hdr["X-Request-Timeout-Ms"] = *tc.header
			}
			if resp, b := e.post(chatBody("hi"), hdr); resp.StatusCode != 200 {
				t.Fatalf("got %d %s", resp.StatusCode, b)
			}
			if len(*seen) != 1 {
				t.Fatalf("jobs seen: %d", len(*seen))
			}
			if got := (*seen)[0].DeadlineMS - fixed.UnixMilli(); got != tc.wantMS {
				t.Fatalf("DeadlineMS offset %d, want %d", got, tc.wantMS)
			}
			if got := metric(t, e.reg, "llmgw_gateway_client_deadline_total", map[string]string{"applied": "yes"}); got != tc.yes {
				t.Errorf("applied=yes %v, want %v", got, tc.yes)
			}
			if got := metric(t, e.reg, "llmgw_gateway_client_deadline_total", map[string]string{"applied": "ignored"}); got != tc.ignore {
				t.Errorf("applied=ignored %v, want %v", got, tc.ignore)
			}
		})
	}
}

// A short client deadline ends the request with 504 well before REQUEST_TIMEOUT.
func TestClientDeadlineTimesOut(t *testing.T) {
	e := newEnv(t, true, func(c *Config) { c.RequestTimeout = 60 * time.Second })
	start := time.Now()
	resp, b := e.post(chatBody("hi"), map[string]string{"X-Request-Timeout-Ms": "200"})
	if resp.StatusCode != 504 || errType(t, b) != "timeout" {
		t.Fatalf("got %d %s", resp.StatusCode, b)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("took %v, header ignored?", d)
	}
}

func ptr(s string) *string { return &s }
