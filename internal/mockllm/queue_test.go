package mockllm

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// gate makes every simulated wait block until the test lets it go.
type gate struct {
	reached chan struct{} // one send per wait that started
	let     chan struct{} // one receive lets one wait finish
}

func newGate() *gate { return &gate{reached: make(chan struct{}, 64), let: make(chan struct{}, 64)} }

func (g *gate) wait(ctx context.Context, _ time.Duration) error {
	g.reached <- struct{}{}
	select {
	case <-g.let:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func bodyFor(text string, stream bool) string {
	return fmt.Sprintf(`{"model":"mock-model","stream":%v,"messages":[{"role":"user","content":%q}]}`, stream, text)
}

// eventually spins (no sleeping) until cond holds.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
		runtime.Gosched()
	}
}

func gaugeVal(t *testing.T, reg *prometheus.Registry, name string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() == name {
			return mf.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatalf("metric %s not found", name)
	return 0
}

func TestQueueDisabledRejectsAtOnce(t *testing.T) {
	cfg := baseCfg()
	cfg.MaxConcurrency = 1
	g := newGate()
	s, reg := newSrv(t, cfg, g.wait)
	done := make(chan int, 1)
	go func() { done <- post(s.Handler(), okBody).Code }()
	<-g.reached
	if rec := post(s.Handler(), okBody); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("code %d, want 429", rec.Code)
	}
	if w := gaugeVal(t, reg, "vllm:num_requests_waiting"); w != 0 {
		t.Fatalf("waiting = %v, want 0", w)
	}
	g.let <- struct{}{}
	if c := <-done; c != 200 {
		t.Fatalf("code %d", c)
	}
}

func TestQueueFIFOAndOverflow(t *testing.T) {
	cfg := baseCfg()
	cfg.MaxConcurrency = 1
	cfg.QueueMax = 2
	g := newGate()
	s, reg := newSrv(t, cfg, g.wait)
	type res struct {
		code int
		body string
	}
	results := make(chan res, 4)
	send := func(txt string) {
		go func() {
			rec := post(s.Handler(), bodyFor(txt, false))
			results <- res{rec.Code, rec.Body.String()}
		}()
	}
	send("AAA")
	<-g.reached
	send("BBB")
	eventually(t, "1 waiting", func() bool { return s.waiting.Load() == 1 })
	send("CCC")
	eventually(t, "2 waiting", func() bool { return s.waiting.Load() == 2 })

	if rec := post(s.Handler(), bodyFor("DDD", false)); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("fourth request %d, want 429", rec.Code)
	}
	if r, w := gaugeVal(t, reg, "vllm:num_requests_running"), gaugeVal(t, reg, "vllm:num_requests_waiting"); r != 1 || w != 2 {
		t.Fatalf("running=%v waiting=%v, want 1 and 2", r, w)
	}
	if got := testutil.ToFloat64(s.gauge); got != 1 {
		t.Fatalf("llmgw_mock_inflight = %v, want 1 (processing only)", got)
	}

	for _, want := range []string{"AAA", "BBB", "CCC"} {
		g.let <- struct{}{}
		r := <-results
		if r.code != 200 || !strings.Contains(r.body, "to: "+want) {
			t.Fatalf("want %s served next, got %d %s", want, r.code, r.body)
		}
		if want != "CCC" {
			<-g.reached // the next waiter was admitted
		}
	}
	eventually(t, "idle", func() bool { return s.inflight.Load() == 0 && s.waiting.Load() == 0 })
	if counter(t, reg, "429") != 1 || counter(t, reg, "200") != 3 {
		t.Fatalf("429=%v 200=%v", counter(t, reg, "429"), counter(t, reg, "200"))
	}
}

func TestQueueCancelWhileWaiting(t *testing.T) {
	cfg := baseCfg()
	cfg.MaxConcurrency = 1
	cfg.QueueMax = 1
	g := newGate()
	s, reg := newSrv(t, cfg, g.wait)
	first := make(chan int, 1)
	go func() { first <- post(s.Handler(), okBody).Code }()
	<-g.reached

	ctx, cancel := context.WithCancel(context.Background())
	waiter := make(chan struct{})
	go func() {
		defer close(waiter)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(okBody)).WithContext(ctx)
		s.Handler().ServeHTTP(httptest.NewRecorder(), req)
	}()
	eventually(t, "1 waiting", func() bool { return s.waiting.Load() == 1 })
	cancel()
	<-waiter
	if w := gaugeVal(t, reg, "vllm:num_requests_waiting"); w != 0 {
		t.Fatalf("waiting = %v after cancel, want 0", w)
	}
	if counter(t, reg, "499") != 1 {
		t.Fatalf("499 = %v, want 1", counter(t, reg, "499"))
	}
	if r := gaugeVal(t, reg, "vllm:num_requests_running"); r != 1 {
		t.Fatalf("running = %v, want 1 (the canceled waiter must not hold a slot)", r)
	}
	g.let <- struct{}{}
	if c := <-first; c != 200 {
		t.Fatalf("first code %d", c)
	}
	eventually(t, "idle", func() bool { return s.inflight.Load() == 0 })
}

func TestKVUsageFollowsStreamProgress(t *testing.T) {
	cfg := baseCfg()
	cfg.PerTokenMS = 1
	cfg.KVCapacityTokens = 100
	g := newGate()
	s, reg := newSrv(t, cfg, g.wait)
	done := make(chan int, 1)
	go func() { done <- post(s.Handler(), bodyFor("hello there general kenobi", true)).Code }()

	kv := func() float64 { return gaugeVal(t, reg, "vllm:kv_cache_usage_perc") }
	<-g.reached // base latency wait: admitted, prompt (4 tokens) counted
	if got := kv(); got != 0.04 {
		t.Fatalf("kv at start = %v, want 0.04", got)
	}
	if r := gaugeVal(t, reg, "vllm:num_requests_running"); r != 1 {
		t.Fatalf("running = %v, want 1", r)
	}
	g.let <- struct{}{}
	<-g.reached // first per-token wait, nothing produced yet
	if got := kv(); got != 0.04 {
		t.Fatalf("kv before first token = %v, want 0.04", got)
	}
	for i := 1; i <= 3; i++ {
		g.let <- struct{}{}
		<-g.reached
		want := float64(4+i) / 100
		if got := kv(); got != want {
			t.Fatalf("kv after %d tokens = %v, want %v", i, got, want)
		}
	}
	for i := 0; i < 64; i++ { // let everything else through
		select {
		case g.let <- struct{}{}:
		default:
		}
	}
	if c := <-done; c != 200 {
		t.Fatalf("code %d", c)
	}
	eventually(t, "kv back to 0", func() bool { return kv() == 0 })
	if r := gaugeVal(t, reg, "vllm:num_requests_running"); r != 0 {
		t.Fatalf("running = %v, want 0", r)
	}
}

func TestKVUsageNonStreamProgressAndRelease(t *testing.T) {
	cfg := baseCfg()
	cfg.PerTokenMS = 1
	cfg.KVCapacityTokens = 100
	g := newGate()
	s, reg := newSrv(t, cfg, g.wait)
	done := make(chan int, 1)
	go func() { done <- post(s.Handler(), okBody).Code }()
	<-g.reached
	g.let <- struct{}{}
	<-g.reached // first per-token wait
	g.let <- struct{}{}
	<-g.reached // one output token produced
	if got := gaugeVal(t, reg, "vllm:kv_cache_usage_perc"); got != 0.05 {
		t.Fatalf("kv = %v, want 0.05", got)
	}
	for i := 0; i < 64; i++ {
		select {
		case g.let <- struct{}{}:
		default:
		}
	}
	<-done
	eventually(t, "kv back to 0", func() bool { return gaugeVal(t, reg, "vllm:kv_cache_usage_perc") == 0 })
}

func TestKVUsageCappedAtOne(t *testing.T) {
	cfg := baseCfg()
	cfg.KVCapacityTokens = 1
	g := newGate()
	s, reg := newSrv(t, cfg, g.wait)
	done := make(chan int, 1)
	go func() { done <- post(s.Handler(), okBody).Code }()
	<-g.reached
	if got := gaugeVal(t, reg, "vllm:kv_cache_usage_perc"); got != 1 {
		t.Fatalf("kv = %v, want 1", got)
	}
	g.let <- struct{}{}
	<-done
	eventually(t, "kv back to 0", func() bool { return gaugeVal(t, reg, "vllm:kv_cache_usage_perc") == 0 })
}

func TestQueueConfigValidate(t *testing.T) {
	for _, tc := range []struct {
		name string
		mod  func(*Config)
		bad  bool
	}{
		{"default", func(*Config) {}, false},
		{"queue 256", func(c *Config) { c.QueueMax = 256 }, false},
		{"queue 257", func(c *Config) { c.QueueMax = 257 }, true},
		{"queue -1", func(c *Config) { c.QueueMax = -1 }, true},
		{"kv -1", func(c *Config) { c.KVCapacityTokens = -1 }, true},
	} {
		c := baseCfg()
		tc.mod(&c)
		if err := c.Validate(); (err != nil) != tc.bad {
			t.Errorf("%s: err = %v, bad = %v", tc.name, err, tc.bad)
		}
	}
}
