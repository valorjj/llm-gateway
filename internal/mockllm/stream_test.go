package mockllm

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/valorjj/llm-gateway/internal/openai"
)

const streamBody = `{"model":"mock-model","stream":true,"messages":[{"role":"user","content":"hello there general kenobi"}]}`
const streamUsageBody = `{"model":"mock-model","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"hello there general kenobi"}]}`

// recordWait records every requested delay.
type recordWait struct {
	mu sync.Mutex
	ds []time.Duration
}

func (r *recordWait) wait(_ context.Context, d time.Duration) error {
	r.mu.Lock()
	r.ds = append(r.ds, d)
	r.mu.Unlock()
	return nil
}

func events(t *testing.T, body string) []string {
	t.Helper()
	var out []string
	for _, blk := range strings.Split(body, "\n\n") {
		if blk == "" {
			continue
		}
		if !strings.HasPrefix(blk, "data: ") {
			t.Fatalf("bad event %q", blk)
		}
		out = append(out, strings.TrimPrefix(blk, "data: "))
	}
	return out
}

func decode(t *testing.T, ev string) openai.ChatChunk {
	t.Helper()
	var c openai.ChatChunk
	if err := json.Unmarshal([]byte(ev), &c); err != nil {
		t.Fatalf("%q: %v", ev, err)
	}
	return c
}

func TestStreamOrderAndContent(t *testing.T) {
	cfg := baseCfg()
	cfg.PerTokenMS = 7
	rw := &recordWait{}
	s, reg := newSrv(t, cfg, rw.wait)
	rec := post(s.Handler(), streamUsageBody)
	if rec.Code != 200 || rec.Header().Get("Content-Type") != "text/event-stream" || !rec.Flushed {
		t.Fatalf("code %d ct %q flushed %v", rec.Code, rec.Header().Get("Content-Type"), rec.Flushed)
	}
	evs := events(t, rec.Body.String())
	n := len(evs)
	if evs[n-1] != "[DONE]" {
		t.Fatalf("last event %q", evs[n-1])
	}
	role := decode(t, evs[0])
	if role.Object != "chat.completion.chunk" || role.Choices[0].Delta.Role != "assistant" ||
		role.Choices[0].Delta.Content != "" || role.Choices[0].FinishReason != nil {
		t.Fatalf("bad role chunk %s", evs[0])
	}
	usage := decode(t, evs[n-2])
	if len(usage.Choices) != 0 || usage.Usage == nil || usage.Usage.PromptTokens != 4 {
		t.Fatalf("bad usage chunk %s", evs[n-2])
	}
	fin := decode(t, evs[n-3])
	if fin.Choices[0].FinishReason == nil || *fin.Choices[0].FinishReason != "stop" || fin.Choices[0].Delta.Content != "" {
		t.Fatalf("bad finish chunk %s", evs[n-3])
	}
	var got strings.Builder
	contents := evs[1 : n-3]
	for _, ev := range contents {
		c := decode(t, ev)
		if c.Choices[0].FinishReason != nil || c.Choices[0].Delta.Role != "" || c.Model != "mock-model" {
			t.Fatalf("bad content chunk %s", ev)
		}
		got.WriteString(c.Choices[0].Delta.Content)
	}
	if usage.Usage.CompletionTokens != len(contents) {
		t.Fatalf("usage %d vs %d chunks", usage.Usage.CompletionTokens, len(contents))
	}

	// Same text as the non-streaming answer.
	var resp openai.ChatResponse
	if err := json.Unmarshal(post(s.Handler(), okBody).Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if got.String() != resp.Choices[0].Message.Content {
		t.Fatalf("stream %q != non-stream %q", got.String(), resp.Choices[0].Message.Content)
	}

	// Waits of the streaming request: one before the role chunk, one per content chunk.
	if len(rw.ds) < 1+len(contents) || rw.ds[0] != 10*time.Millisecond {
		t.Fatalf("waits %v", rw.ds)
	}
	for _, d := range rw.ds[1 : 1+len(contents)] {
		if d != 7*time.Millisecond {
			t.Fatalf("inter-token wait %v, want 7ms", d)
		}
	}
	if counter(t, reg, "200") != 2 {
		t.Fatal("200 count")
	}
}

func TestStreamWithoutUsage(t *testing.T) {
	s, _ := newSrv(t, baseCfg(), noWait)
	evs := events(t, post(s.Handler(), streamBody).Body.String())
	for _, ev := range evs[:len(evs)-1] {
		if decode(t, ev).Usage != nil {
			t.Fatalf("unexpected usage chunk %s", ev)
		}
	}
	last := decode(t, evs[len(evs)-2])
	if last.Choices[0].FinishReason == nil {
		t.Fatalf("finish chunk missing before [DONE]: %s", evs[len(evs)-2])
	}
}

func setFault(t *testing.T, url, body string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPut, url+"/admin/fault", strings.NewReader(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("fault %d", resp.StatusCode)
	}
}

func TestStreamBreakAfter(t *testing.T) {
	s, reg := newSrv(t, baseCfg(), noWait)
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	setFault(t, ts.URL, `{"stream_break_after":2}`)

	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(streamBody))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	var data []string
	for sc.Scan() {
		if strings.HasPrefix(sc.Text(), "data: ") {
			data = append(data, sc.Text())
		}
	}
	if len(data) != 2 {
		t.Fatalf("got %d chunks %v, want 2", len(data), data)
	}
	if sc.Err() == nil {
		t.Fatal("expected a truncated body error (connection cut without terminating chunk)")
	}
	for _, d := range data {
		if d == "data: [DONE]" {
			t.Fatal("[DONE] must not be sent")
		}
	}
	if counter(t, reg, codeBroken) != 1 {
		t.Fatal("broken stream not counted")
	}
	waitInflight0(t, s)
}

func waitInflight0(t *testing.T, s *Server) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for testutil.ToFloat64(s.gauge) != 0 || s.inflight.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("inflight did not return to 0")
		}
		time.Sleep(5 * time.Millisecond) // polling a gauge in a test, not a simulated delay
	}
}

func TestStreamStallAfter(t *testing.T) {
	s, reg := newSrv(t, baseCfg(), noWait)
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	setFault(t, ts.URL, `{"stream_stall_after":2}`)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/chat/completions", strings.NewReader(streamBody))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	br := bufio.NewReader(resp.Body)
	for range 2 { // two events: "data: ...\n" + "\n"
		for range 2 {
			if _, err := br.ReadString('\n'); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got := s.inflight.Load(); got != 1 {
		t.Fatalf("inflight while stalled = %d, want 1", got)
	}
	// Nothing more arrives while stalled.
	got := make(chan error, 1)
	go func() { _, err := br.ReadString('\n'); got <- err }()
	select {
	case err := <-got:
		t.Fatalf("read returned while stalled: %v", err)
	case <-time.After(100 * time.Millisecond): // negative check: real time needed to show nothing arrives
	}
	cancel()
	<-got
	waitInflight0(t, s)
	if counter(t, reg, "499") != 1 {
		t.Fatal("stalled stream not counted as canceled")
	}
}

func TestStreamHoldsConcurrencySlot(t *testing.T) {
	cfg := baseCfg()
	cfg.MaxConcurrency = 1
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	wait := func(ctx context.Context, _ time.Duration) error {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s, _ := newSrv(t, cfg, wait)
	done := make(chan int, 1)
	go func() { done <- post(s.Handler(), streamBody).Code }()
	<-started
	if rec := post(s.Handler(), okBody); rec.Code != 429 {
		t.Fatalf("second request %d, want 429", rec.Code)
	}
	close(release)
	if c := <-done; c != 200 {
		t.Fatalf("stream code %d", c)
	}
}

func TestStreamFailRateBeforeFirstChunk(t *testing.T) {
	s, _ := newSrv(t, baseCfg(), noWait)
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	setFault(t, ts.URL, `{"fail_rate":1}`)
	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(streamBody))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 500 || !strings.Contains(string(b), "injected failure") {
		t.Fatalf("code %d body %s", resp.StatusCode, b)
	}
}

func TestStreamFaultValidation(t *testing.T) {
	s, _ := newSrv(t, baseCfg(), noWait)
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/admin/fault", strings.NewReader(`{"stream_break_after":-1}`)))
	if rec.Code != 400 {
		t.Fatalf("code %d", rec.Code)
	}
}
