package mockllm

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/valorjj/llm-gateway/internal/openai"
)

func baseCfg() Config {
	return Config{Model: "mock-model", LatencyMS: 10, JitterMS: 0, PerTokenMS: 0, MaxConcurrency: 16, Seed: 1}
}

func noWait(context.Context, time.Duration) error { return nil }

func newSrv(t *testing.T, cfg Config, w WaitFunc) (*Server, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	s, err := New(cfg, reg, WithWait(w))
	if err != nil {
		t.Fatal(err)
	}
	return s, reg
}

func post(h http.Handler, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
	return rec
}

const okBody = `{"model":"mock-model","messages":[{"role":"user","content":"hello there general kenobi"}]}`

func counter(t *testing.T, reg *prometheus.Registry, code string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != "llmgw_mock_requests_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "code" && l.GetValue() == code {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

func TestOKAndDeterministic(t *testing.T) {
	s, reg := newSrv(t, baseCfg(), noWait)
	var contents [2]string
	for i := range contents {
		rec := post(s.Handler(), okBody)
		if rec.Code != 200 {
			t.Fatalf("code %d: %s", rec.Code, rec.Body)
		}
		var resp openai.ChatResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(resp.ID, "chatcmpl-mock-") || resp.Object != "chat.completion" || resp.Created == 0 ||
			resp.Model != "mock-model" || len(resp.Choices) != 1 || resp.Choices[0].Message.Role != "assistant" ||
			resp.Choices[0].FinishReason == "" || resp.Usage.PromptTokens != 4 || resp.Usage.CompletionTokens == 0 ||
			resp.Usage.TotalTokens != resp.Usage.PromptTokens+resp.Usage.CompletionTokens {
			t.Fatalf("bad response: %+v", resp)
		}
		contents[i] = resp.Choices[0].Message.Content
	}
	if contents[0] != contents[1] {
		t.Fatalf("not deterministic: %q vs %q", contents[0], contents[1])
	}
	if got := counter(t, reg, "200"); got != 2 {
		t.Fatalf("200 count = %v", got)
	}
}

func TestMaxTokens(t *testing.T) {
	s, _ := newSrv(t, baseCfg(), noWait)
	rec := post(s.Handler(), `{"model":"mock-model","max_tokens":3,"messages":[{"role":"user","content":"a b c d e f"}]}`)
	var resp openai.ChatResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Usage.CompletionTokens > 3 || resp.Choices[0].FinishReason != "length" {
		t.Fatalf("usage=%+v finish=%s", resp.Usage, resp.Choices[0].FinishReason)
	}
}

func TestRequestErrors(t *testing.T) {
	s, reg := newSrv(t, baseCfg(), noWait)
	for name, tc := range map[string]struct {
		body string
		code int
	}{
		"bad json":      {`{`, 400},
		"empty msgs":    {`{"model":"mock-model","messages":[]}`, 400},
		"stream":        {`{"model":"mock-model","stream":true,"messages":[{"role":"user","content":"x"}]}`, 400},
		"unknown model": {`{"model":"nope","messages":[{"role":"user","content":"x"}]}`, 404},
	} {
		if rec := post(s.Handler(), tc.body); rec.Code != tc.code {
			t.Errorf("%s: code %d want %d", name, rec.Code, tc.code)
		}
	}
	if counter(t, reg, "400") != 3 || counter(t, reg, "404") != 1 {
		t.Fatal("error metrics mismatch")
	}
}

func TestConcurrencyLimit429(t *testing.T) {
	cfg := baseCfg()
	cfg.MaxConcurrency = 2
	started := make(chan struct{}, 4)
	release := make(chan struct{}, 4)
	wait := func(ctx context.Context, _ time.Duration) error {
		started <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s, reg := newSrv(t, cfg, wait)
	codes := make(chan int, 4)
	for range 2 {
		go func() { codes <- post(s.Handler(), okBody).Code }()
	}
	<-started
	<-started
	if got := testutil.ToFloat64(s.gauge); got != 2 {
		t.Fatalf("inflight = %v, want 2", got)
	}
	if rec := post(s.Handler(), okBody); rec.Code != 429 {
		t.Fatalf("third request code %d, want 429", rec.Code)
	}
	release <- struct{}{}
	if c := <-codes; c != 200 {
		t.Fatalf("released request code %d", c)
	}
	// A slot is free again (the released handler may still be returning; retry until it is).
	go func() { codes <- post(s.Handler(), okBody).Code }()
	release <- struct{}{}
	release <- struct{}{}
	for range 2 {
		if c := <-codes; c != 200 {
			t.Fatalf("code %d, want 200", c)
		}
	}
	if counter(t, reg, "429") != 1 || counter(t, reg, "200") != 3 {
		t.Fatalf("metrics: 429=%v 200=%v", counter(t, reg, "429"), counter(t, reg, "200"))
	}
	if got := testutil.ToFloat64(s.gauge); got != 0 {
		t.Fatalf("inflight = %v, want 0", got)
	}
}

func TestFailRateAndFaultEndpoint(t *testing.T) {
	cfg := baseCfg()
	cfg.FailRate = 1
	s, reg := newSrv(t, cfg, noWait)
	if rec := post(s.Handler(), okBody); rec.Code != 500 {
		t.Fatalf("code %d, want 500", rec.Code)
	}
	put := func(body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/admin/fault", strings.NewReader(body)))
		return rec
	}
	for _, bad := range []string{`{`, `{"fail_rate":2}`, `{"fail_rate":-1}`, `{"latency_ms":-5}`, `{"bogus":1}`} {
		if rec := put(bad); rec.Code != 400 {
			t.Errorf("%s: code %d, want 400", bad, rec.Code)
		}
	}
	if rec := post(s.Handler(), okBody); rec.Code != 500 {
		t.Fatal("bad fault JSON must not change state")
	}
	if rec := put(`{"fail_rate":0,"latency_ms":77}`); rec.Code != 200 {
		t.Fatalf("put code %d: %s", rec.Code, rec.Body)
	}
	if rec := post(s.Handler(), okBody); rec.Code != 200 {
		t.Fatalf("code %d, want 200 after fault cleared", rec.Code)
	}
	if d := s.Delay(0); d != 77*time.Millisecond {
		t.Fatalf("latency after fault = %v", d)
	}
	if counter(t, reg, "500") != 2 || counter(t, reg, "200") != 1 {
		t.Fatal("metrics mismatch")
	}
}

func TestClientCancel(t *testing.T) {
	started := make(chan struct{})
	wait := func(ctx context.Context, _ time.Duration) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}
	s, reg := newSrv(t, baseCfg(), wait)
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(okBody)).WithContext(ctx)
	done := make(chan struct{})
	go func() {
		s.Handler().ServeHTTP(httptest.NewRecorder(), req)
		close(done)
	}()
	<-started
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not return after cancel")
	}
	if got := testutil.ToFloat64(s.gauge); got != 0 {
		t.Fatalf("inflight = %v, want 0", got)
	}
	if counter(t, reg, "499") != 1 {
		t.Fatal("canceled request not counted")
	}
}

func TestDelay(t *testing.T) {
	cfg := Config{Model: "m", LatencyMS: 100, JitterMS: 20, PerTokenMS: 5, MaxConcurrency: 1, Seed: 42}
	a, _ := newSrv(t, cfg, noWait)
	b, _ := newSrv(t, cfg, noWait)
	varied := false
	var first time.Duration
	for i := range 50 {
		da, db := a.Delay(10), b.Delay(10)
		if da != db {
			t.Fatalf("same seed diverged at %d: %v vs %v", i, da, db)
		}
		if da < 150*time.Millisecond || da > 170*time.Millisecond {
			t.Fatalf("delay %v outside [150ms,170ms]", da)
		}
		if i == 0 {
			first = da
		} else if da != first {
			varied = true
		}
	}
	if !varied {
		t.Fatal("jitter never varied")
	}
}

func TestModelsHealthzMetrics(t *testing.T) {
	s, _ := newSrv(t, baseCfg(), noWait)
	for path, want := range map[string]string{"/v1/models": "mock-model", "/healthz": "", "/metrics": "llmgw_mock_inflight"} {
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != 200 || !strings.Contains(rec.Body.String(), want) {
			t.Errorf("%s: code %d body %q", path, rec.Code, rec.Body)
		}
	}
}

func TestConfigValidate(t *testing.T) {
	bad := baseCfg()
	bad.FailRate = 1.5
	bad.MaxConcurrency = 0
	err := bad.Validate()
	if err == nil || !strings.Contains(err.Error(), "MOCK_FAIL_RATE") || !strings.Contains(err.Error(), "MOCK_MAX_CONCURRENCY") {
		t.Fatalf("err = %v", err)
	}
}
