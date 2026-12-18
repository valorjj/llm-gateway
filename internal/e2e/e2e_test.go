// Package e2e wires one gateway, two workers, three real mockllm handlers
// (httptest) and a real Redis into a single test process and checks the
// scenarios of plan.md T7. Nothing here is faked except the network location.
package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"github.com/valorjj/llm-gateway/internal/backend"
	"github.com/valorjj/llm-gateway/internal/gateway"
	"github.com/valorjj/llm-gateway/internal/mockllm"
	"github.com/valorjj/llm-gateway/internal/queue"
	"github.com/valorjj/llm-gateway/internal/redistest"
	"github.com/valorjj/llm-gateway/internal/reply"
	"github.com/valorjj/llm-gateway/internal/worker"
)

const (
	publicModel = "pub-model"
	mockModel   = "mock-model"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// gate holds the first n mock calls until release is closed (or the call's
// context ends). Other calls wait for the normal short latency.
type gate struct {
	hold    atomic.Int64
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newGate(n int) *gate {
	g := &gate{entered: make(chan struct{}, 1000), release: make(chan struct{})}
	g.hold.Store(int64(n))
	return g
}

func (g *gate) open() { g.once.Do(func() { close(g.release) }) }

func (g *gate) wait(ctx context.Context, d time.Duration) error {
	if g.hold.Add(-1) >= 0 {
		g.entered <- struct{}{}
		select {
		case <-g.release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type mockNode struct {
	name  string
	srv   *httptest.Server
	reg   *prometheus.Registry
	calls atomic.Int64 // chat requests that reached the mock
}

type workerNode struct {
	name   string
	reg    *prometheus.Registry
	cancel context.CancelFunc
	done   chan struct{}
}

type opts struct {
	latencyMS    int
	perTokenMS   int   // mock delay between stream content chunks
	gate         *gate // nil: no holding
	maxQueue     int64
	reqTimeout   time.Duration
	breakerOpen  time.Duration
	limits       [3]int // max_concurrency of mock-a, -b, -c
	workerConc   int
	maxAttempts  int
	attemptTO    time.Duration
	breakerFails int
}

func defaults() opts {
	return opts{
		latencyMS: 20, maxQueue: 1000, reqTimeout: 10 * time.Second, breakerOpen: 800 * time.Millisecond,
		limits: [3]int{2, 3, 3}, workerConc: 4, maxAttempts: 3, attemptTO: 3 * time.Second, breakerFails: 2,
	}
}

type cluster struct {
	t        *testing.T
	o        opts
	rdb      *redis.Client
	prefix   string
	mocks    []*mockNode
	backends []backend.Backend
	gwURL    string
	gwReg    *prometheus.Registry
	hc       *http.Client
}

func newCluster(t *testing.T, o opts) *cluster {
	t.Helper()
	rdb, prefix := redistest.New(t)
	c := &cluster{t: t, o: o, rdb: rdb, prefix: prefix}
	c.hc = &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 100}, Timeout: 30 * time.Second}
	t.Cleanup(c.hc.CloseIdleConnections)

	for i, name := range []string{"mock-a", "mock-b", "mock-c"} {
		var mopts []mockllm.Option
		if o.gate != nil {
			mopts = append(mopts, mockllm.WithWait(o.gate.wait))
		}
		reg := prometheus.NewRegistry()
		m, err := mockllm.New(mockllm.Config{Model: mockModel, LatencyMS: o.latencyMS, PerTokenMS: o.perTokenMS, MaxConcurrency: 100, Seed: int64(i + 1)}, reg, mopts...)
		if err != nil {
			t.Fatal(err)
		}
		n := &mockNode{name: name, reg: reg}
		h := m.Handler()
		n.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				n.calls.Add(1)
			}
			h.ServeHTTP(w, r)
		}))
		t.Cleanup(n.srv.Close)
		c.mocks = append(c.mocks, n)
		tier := 1
		if i > 0 {
			tier = 2
		}
		c.backends = append(c.backends, backend.Backend{Name: name, URL: n.srv.URL, Model: mockModel, Tier: tier, MaxConcurrency: o.limits[i]})
	}

	// Gateway: Serve is not used (it needs a listener and a shutdown dance);
	// the dispatcher and handler are started directly like cmd/gateway does.
	c.gwReg = prometheus.NewRegistry()
	disp := reply.NewDispatcher(rdb, prefix, "gw-e2e", c.gwReg)
	g := gateway.New(gateway.Config{PodName: "gw-e2e", ModelName: publicModel, MaxQueue: o.maxQueue,
		RequestTimeout: o.reqTimeout, MaxBodyBytes: 1 << 20,
		StreamIdleTimeout: time.Second, StreamMaxDuration: 3 * time.Second, Redis: rdb, KeyPrefix: prefix}, queue.New(rdb, prefix), disp, c.gwReg, quiet)
	dctx, dcancel := context.WithCancel(context.Background())
	ddone := make(chan struct{})
	go func() { _ = disp.Run(dctx); close(ddone) }()
	t.Cleanup(func() { dcancel(); <-ddone })
	redistest.Eventually(t, disp.Ready, 3*time.Second)
	srv := httptest.NewServer(g.Handler())
	t.Cleanup(srv.Close)
	c.gwURL = srv.URL
	return c
}

func (c *cluster) startWorker(name string, shutdownTimeout time.Duration) *workerNode {
	c.t.Helper()
	reg := prometheus.NewRegistry()
	w, err := worker.New(worker.Options{
		Redis: c.rdb, Prefix: c.prefix, PodName: name, Backends: c.backends,
		Concurrency: c.o.workerConc, AttemptTimeout: c.o.attemptTO, MaxAttempts: c.o.maxAttempts,
		BreakerFailures: c.o.breakerFails, BreakerOpen: c.o.breakerOpen, BreakerWindow: 10 * time.Second,
		HeartbeatInterval: 100 * time.Millisecond, ClaimMinIdle: 400 * time.Millisecond, MaxDeliveries: 5,
		ReplyTTL: time.Minute, ConsumerGCInterval: time.Minute, ConsumerGCIdle: time.Hour, ShutdownTimeout: shutdownTimeout, Registerer: reg, Logger: quiet,
		StreamIdleTimeout: time.Second, StreamMaxDuration: 3 * time.Second, SlotLease: time.Second, CancelPollInterval: 100 * time.Millisecond,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &workerNode{name: name, reg: reg, cancel: cancel, done: make(chan struct{})}
	go func() { _ = w.Run(ctx); close(n.done) }()
	c.t.Cleanup(func() { cancel(); <-n.done })
	return n
}

type result struct {
	code    int
	backend string
	body    string
}

func (c *cluster) chat(content string) result {
	body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}]}`, publicModel, content)
	resp, err := c.hc.Post(c.gwURL+"/v1/chat/completions", "application/json", bytes.NewReader([]byte(body)))
	if err != nil {
		return result{code: -1, body: err.Error()}
	}
	defer resp.Body.Close() //nolint:errcheck // test client
	b, _ := io.ReadAll(resp.Body)
	return result{code: resp.StatusCode, backend: resp.Header.Get("X-LLMGW-Backend"), body: string(b)}
}

// chatAll sends n requests concurrently.
func (c *cluster) chatAll(n int, prefix string) []result {
	out := make([]result, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out[i] = c.chat(fmt.Sprintf("%s-%d", prefix, i))
		}()
	}
	wg.Wait()
	return out
}

func (c *cluster) setFault(m *mockNode, failRate float64) {
	c.t.Helper()
	c.putFault(m, fmt.Sprintf(`{"fail_rate":%g}`, failRate))
}

func (c *cluster) putFault(m *mockNode, body string) {
	c.t.Helper()
	req, _ := http.NewRequest(http.MethodPut, m.srv.URL+"/admin/fault", strings.NewReader(body))
	resp, err := c.hc.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close() //nolint:errcheck // test client
	if resp.StatusCode != 200 {
		c.t.Fatalf("fault status %d", resp.StatusCode)
	}
}

// metric sums a counter over registries, selecting series by label values.
func metric(t *testing.T, name string, labels map[string]string, regs ...*prometheus.Registry) float64 {
	t.Helper()
	var sum float64
	for _, r := range regs {
		mfs, err := r.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, mf := range mfs {
			if mf.GetName() != name {
				continue
			}
		next:
			for _, m := range mf.GetMetric() {
				for k, v := range labels {
					found := false
					for _, lp := range m.GetLabel() {
						if lp.GetName() == k && lp.GetValue() == v {
							found = true
						}
					}
					if !found {
						continue next
					}
				}
				sum += m.GetCounter().GetValue()
			}
		}
	}
	return sum
}

func regs(ws ...*workerNode) []*prometheus.Registry {
	var out []*prometheus.Registry
	for _, w := range ws {
		out = append(out, w.reg)
	}
	return out
}

func countBackends(rs []result) map[string]int {
	m := map[string]int{}
	for _, r := range rs {
		m[r.backend]++
	}
	return m
}

func TestTierFirst(t *testing.T) {
	c := newCluster(t, defaults())
	c.startWorker("w1", 10*time.Second)
	c.startWorker("w2", 10*time.Second)
	for i := 0; i < 20; i++ { // one at a time: low load must always land on tier 1
		r := c.chat(fmt.Sprintf("hello %d", i))
		if r.code != 200 || r.backend != "mock-a" {
			t.Fatalf("request %d: code=%d backend=%q body=%s", i, r.code, r.backend, r.body)
		}
		if !strings.Contains(r.body, `"model":"`+publicModel+`"`) {
			t.Fatalf("request %d: model not rewritten: %s", i, r.body)
		}
	}
	if got := c.mocks[1].calls.Load() + c.mocks[2].calls.Load(); got != 0 {
		t.Fatalf("tier 2 received %d calls under low load", got)
	}
}

func TestOverflowSpreads(t *testing.T) {
	o := defaults()
	o.latencyMS = 200 // keep requests overlapping so tier 1 (limit 2) saturates
	c := newCluster(t, o)
	c.startWorker("w1", 10*time.Second)
	c.startWorker("w2", 10*time.Second)
	rs := c.chatAll(16, "burst")
	for i, r := range rs {
		if r.code != 200 {
			t.Fatalf("request %d: code=%d body=%s", i, r.code, r.body)
		}
	}
	by := countBackends(rs)
	t.Logf("backend distribution: %v", by)
	if by["mock-a"] == 0 {
		t.Fatal("tier 1 unused")
	}
	if by["mock-b"]+by["mock-c"] == 0 {
		t.Fatalf("nothing overflowed to tier 2: %v", by)
	}
}

func TestFaultFallbackAndRecovery(t *testing.T) {
	c := newCluster(t, defaults())
	w1 := c.startWorker("w1", 10*time.Second)
	w2 := c.startWorker("w2", 10*time.Second)
	a := c.mocks[0]

	// Scenario 3: mock-a fails every call.
	c.setFault(a, 1)
	for i := 0; i < 6 && metric(t, "llmgw_worker_breaker_opened_total", map[string]string{"backend": "mock-a"}, regs(w1, w2)...) < 1; i++ {
		r := c.chat(fmt.Sprintf("fault %d", i))
		if r.code != 200 {
			t.Fatalf("during fault: code=%d body=%s", r.code, r.body)
		}
		if r.backend == "mock-a" {
			t.Fatalf("a failing backend answered: %s", r.body)
		}
	}
	redistest.Eventually(t, func() bool {
		return metric(t, "llmgw_worker_breaker_opened_total", map[string]string{"backend": "mock-a"}, regs(w1, w2)...) >= 1
	}, 5*time.Second)
	if f := metric(t, "llmgw_worker_fallbacks_total", map[string]string{"from": "mock-a"}, regs(w1, w2)...); f < 1 {
		t.Fatalf("fallbacks_total{from=mock-a}=%v, want >=1", f)
	}

	before := a.calls.Load()
	for i := 0; i < 6; i++ { // well inside BREAKER_OPEN: a must not be called again
		if r := c.chat(fmt.Sprintf("open %d", i)); r.code != 200 || r.backend == "mock-a" {
			t.Fatalf("while open: code=%d backend=%q", r.code, r.backend)
		}
	}
	if after := a.calls.Load(); after != before {
		t.Fatalf("mock-a calls grew %d -> %d while the breaker was open", before, after)
	}

	// Scenario 4: clear the fault; after BREAKER_OPEN tier 1 is used again.
	c.setFault(a, 0)
	redistest.Eventually(t, func() bool {
		r := c.chat("recover")
		return r.code == 200 && r.backend == "mock-a"
	}, 10*time.Second)
}

func TestAdmissionControl(t *testing.T) {
	o := defaults()
	o.maxQueue = 5
	o.reqTimeout = 2 * time.Second
	o.gate = newGate(1 << 30) // hold every mock call
	c := newCluster(t, o)
	c.startWorker("w1", 0)
	c.startWorker("w2", 0)
	// Release a little later so the queued part can finish with 200.
	time.AfterFunc(700*time.Millisecond, o.gate.open)
	t.Cleanup(o.gate.open)

	rs := c.chatAll(30, "load")
	codes := map[int]int{}
	for _, r := range rs {
		codes[r.code]++
	}
	t.Logf("codes: %v", codes)
	if codes[429] == 0 {
		t.Fatalf("no 429 under overload: %v", codes)
	}
	for code, n := range codes {
		if code != 200 && code != 429 && code != 504 {
			t.Fatalf("unexpected status %d x%d: %v", code, n, codes)
		}
	}
	if codes[200] == 0 {
		t.Logf("note: no 200 at all: %v", codes)
	}
}

func TestDeadWorkerReclaimed(t *testing.T) {
	o := defaults()
	o.reqTimeout = 8 * time.Second
	o.gate = newGate(1) // only the first mock call is held
	c := newCluster(t, o)
	t.Cleanup(o.gate.open)
	x := c.startWorker("wx", 0) // ShutdownTimeout 0: cancelling it imitates a crash
	y := c.startWorker("wy", 0) // either one may be the one killed: both must die like a crash

	res := make(chan result, 1)
	go func() { res <- c.chat("hold me") }()
	select {
	case <-o.gate.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no mock call was held")
	}

	ctx := context.Background()
	var holder string
	redistest.Eventually(t, func() bool {
		ps, err := c.rdb.XPendingExt(ctx, &redis.XPendingExtArgs{Stream: c.prefix + "jobs", Group: "workers", Start: "-", End: "+", Count: 10}).Result()
		if err != nil || len(ps) != 1 {
			return false
		}
		holder = ps[0].Consumer
		return true
	}, 3*time.Second)

	dead, alive := x, y
	if strings.HasPrefix(holder, "wy-") {
		dead, alive = y, x
	}
	t.Logf("job held by %s; killing %s", holder, dead.name)
	dead.cancel()
	<-dead.done
	_ = alive
	o.gate.open()

	select {
	case r := <-res:
		if r.code != 200 {
			t.Fatalf("client got %d: %s", r.code, r.body)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("client got no answer after the worker died")
	}
	if n := metric(t, "llmgw_worker_reclaimed_total", nil, alive.reg); n != 1 {
		t.Fatalf("reclaimed_total on the surviving worker = %v, want 1", n)
	}
}

// ---- streaming (plan.md T20) ----

// words returns "w0 w1 ... w{n-1}": the mock repeats the user message, so a
// unique-word prompt makes duplicated or reordered chunks visible.
func words(n int) string {
	w := make([]string, n)
	for i := range w {
		w[i] = fmt.Sprintf("w%d", i)
	}
	return strings.Join(w, " ")
}

type streamResp struct {
	resp  *http.Response
	lines *bufio.Scanner
}

// openStream posts a stream request and returns once the headers arrive.
func (c *cluster) openStream(content string) *streamResp {
	c.t.Helper()
	body := fmt.Sprintf(`{"model":%q,"stream":true,"messages":[{"role":"user","content":%q}]}`, publicModel, content)
	resp, err := c.hc.Post(c.gwURL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() { _ = resp.Body.Close() })
	return &streamResp{resp: resp, lines: bufio.NewScanner(resp.Body)}
}

// nextData returns the payload of the next "data:" line; ok is false at EOF.
func (s *streamResp) nextData() (string, bool) {
	for s.lines.Scan() {
		if d, ok := strings.CutPrefix(s.lines.Text(), "data: "); ok {
			return d, true
		}
	}
	return "", false
}

type chunkJSON struct {
	Choices []struct {
		Delta struct {
			Content string `json:"content"`
		} `json:"delta"`
	} `json:"choices"`
}

func contentOf(d string) string {
	var ch chunkJSON
	if json.Unmarshal([]byte(d), &ch) == nil && len(ch.Choices) > 0 {
		return ch.Choices[0].Delta.Content
	}
	return ""
}

// replyTokens are the stream tokens of the mock's reply to prompt: the mock
// answers "Mock reply <id> to: <prompt>" word by word (the id is random, so
// callers skip index 2).
func replyTokens(prompt string) []string {
	return append([]string{"Mock", "reply", "?", "to:"}, strings.Fields(prompt)...)
}

// readAll consumes the stream: content pieces, whether [DONE] came, and the
// error line (if any).
func (s *streamResp) readAll() (content []string, done bool, errLine string) {
	for {
		d, ok := s.nextData()
		if !ok {
			return
		}
		if d == "[DONE]" {
			done = true
			continue
		}
		if strings.Contains(d, `"error"`) {
			errLine = d
			continue
		}
		if c := contentOf(d); c != "" {
			content = append(content, c)
		}
	}
}

func gauge(t *testing.T, name string, reg *prometheus.Registry) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var sum float64
	for _, mf := range mfs {
		if mf.GetName() == name {
			for _, m := range mf.GetMetric() {
				sum += m.GetGauge().GetValue()
			}
		}
	}
	return sum
}

// settled reports that no mock call is in flight, no slot is held and the job
// stream is empty (acked and deleted).
func (c *cluster) settled() bool {
	ctx := context.Background()
	for _, m := range c.mocks {
		if gauge(c.t, "llmgw_mock_inflight", m.reg) != 0 {
			return false
		}
	}
	for _, b := range c.backends {
		if n, err := c.rdb.ZCard(ctx, c.prefix+"slots:"+b.Name).Result(); err != nil || n != 0 {
			return false
		}
	}
	n, err := c.rdb.XLen(ctx, c.prefix+"jobs").Result()
	return err == nil && n == 0
}

func TestStreamMatchesNonStream(t *testing.T) {
	o := defaults()
	o.perTokenMS = 5
	c := newCluster(t, o)
	c.startWorker("w1", 10*time.Second)
	prompt := words(12)

	s := c.openStream(prompt)
	if s.resp.StatusCode != 200 || !strings.HasPrefix(s.resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("status=%d content-type=%q", s.resp.StatusCode, s.resp.Header.Get("Content-Type"))
	}
	if s.resp.Header.Get("X-LLMGW-Backend") != "mock-a" || s.resp.Header.Get("X-LLMGW-Attempts") != "1" {
		t.Fatalf("headers: backend=%q attempts=%q", s.resp.Header.Get("X-LLMGW-Backend"), s.resp.Header.Get("X-LLMGW-Attempts"))
	}
	content, done, errLine := s.readAll()
	if !done || errLine != "" {
		t.Fatalf("done=%v errLine=%q", done, errLine)
	}
	if len(content) != len(replyTokens(prompt)) {
		t.Fatalf("got %d content chunks, want %d: %q", len(content), len(replyTokens(prompt)), content)
	}

	plain := c.chat(prompt)
	var full struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal([]byte(plain.body), &full); err != nil || len(full.Choices) == 0 {
		t.Fatalf("non-stream body: %v %s", err, plain.body)
	}
	// The reply id differs per request; everything after "to:" must match.
	tail := func(x string) string { return x[strings.Index(x, "to:"):] }
	if got, want := tail(strings.Join(content, "")), tail(full.Choices[0].Message.Content); got != want {
		t.Fatalf("stream content %q != non-stream content %q", got, want)
	}
	redistest.Eventually(t, c.settled, 3*time.Second)
}

func TestStreamFallbackBeforeFirstChunk(t *testing.T) {
	c := newCluster(t, defaults())
	c.startWorker("w1", 10*time.Second)
	c.setFault(c.mocks[0], 1)

	s := c.openStream(words(6))
	if s.resp.StatusCode != 200 || s.resp.Header.Get("X-LLMGW-Attempts") != "2" || s.resp.Header.Get("X-LLMGW-Backend") == "mock-a" {
		t.Fatalf("status=%d attempts=%q backend=%q", s.resp.StatusCode, s.resp.Header.Get("X-LLMGW-Attempts"), s.resp.Header.Get("X-LLMGW-Backend"))
	}
	content, done, errLine := s.readAll()
	if !done || errLine != "" || len(content) != len(replyTokens(words(6))) {
		t.Fatalf("done=%v errLine=%q content=%q", done, errLine, content)
	}
}

func TestStreamBreakAfterFirstChunk(t *testing.T) {
	c := newCluster(t, defaults())
	w := c.startWorker("w1", 10*time.Second)
	c.putFault(c.mocks[0], `{"stream_break_after":2}`)

	s := c.openStream(words(10))
	if s.resp.StatusCode != 200 {
		t.Fatalf("status=%d", s.resp.StatusCode)
	}
	_, done, errLine := s.readAll()
	if done || errLine == "" {
		t.Fatalf("want an error line and no [DONE]: done=%v errLine=%q", done, errLine)
	}
	// No fallback once the first chunk is out: tier 2 never sees the request.
	if n := c.mocks[1].calls.Load() + c.mocks[2].calls.Load(); n != 0 {
		t.Fatalf("tier 2 got %d calls after a mid-stream break", n)
	}
	if n := metric(t, "llmgw_gateway_streams_total", map[string]string{"result": "upstream_error"}, c.gwReg); n != 1 {
		t.Fatalf("streams_total{upstream_error}=%v, want 1", n)
	}
	redistest.Eventually(t, c.settled, 3*time.Second)
	_ = w
}

func TestStreamClientCancel(t *testing.T) {
	o := defaults()
	o.perTokenMS = 100
	c := newCluster(t, o)
	c.startWorker("w1", 10*time.Second)

	s := c.openStream(words(40)) // ~4s of tokens at 100ms
	if _, ok := s.nextData(); !ok {
		t.Fatal("no first chunk")
	}
	start := time.Now()
	_ = s.resp.Body.Close() // the client walks away mid-stream
	redistest.Eventually(t, c.settled, 2*time.Second)
	t.Logf("settled %v after disconnect", time.Since(start))
	if n := metric(t, "llmgw_gateway_cancels_sent_total", nil, c.gwReg); n < 1 {
		t.Fatalf("cancels_sent_total=%v, want >=1", n)
	}
}

func TestStreamDeadWorker(t *testing.T) {
	o := defaults()
	o.perTokenMS = 100
	c := newCluster(t, o)
	x := c.startWorker("wx", 0) // ShutdownTimeout 0: cancelling imitates a crash
	y := c.startWorker("wy", 0)

	prompt := words(40)
	s := c.openStream(prompt)
	var all []string
	for len(all) < 6 { // some chunks are out before the worker dies
		d, ok := s.nextData()
		if !ok {
			t.Fatal("stream ended before the worker was killed")
		}
		if c := contentOf(d); c != "" {
			all = append(all, c)
		}
	}
	ctx := context.Background()
	var holder string
	redistest.Eventually(t, func() bool {
		ps, err := c.rdb.XPendingExt(ctx, &redis.XPendingExtArgs{Stream: c.prefix + "jobs", Group: "workers", Start: "-", End: "+", Count: 10}).Result()
		if err != nil || len(ps) != 1 {
			return false
		}
		holder = ps[0].Consumer
		return true
	}, 3*time.Second)
	dead, alive := x, y
	if strings.HasPrefix(holder, "wy-") {
		dead, alive = y, x
	}
	dead.cancel()
	<-dead.done

	content, done, errLine := s.readAll()
	if done || errLine == "" {
		t.Fatalf("want an error line and no [DONE]: done=%v errLine=%q", done, errLine)
	}
	all = append(all, content...)
	want := replyTokens(prompt)
	if len(all) >= len(want) {
		t.Fatalf("stream completed (%d chunks): the worker death was not seen", len(all))
	}
	for i, got := range all { // a duplicated or replayed chunk breaks the prefix
		if i != 2 && strings.TrimSpace(got) != want[i] {
			t.Fatalf("chunk %d = %q, want %q (all=%q)", i, got, want[i], all)
		}
	}
	redistest.Eventually(t, func() bool {
		return metric(t, "llmgw_worker_jobs_total", map[string]string{"outcome": "stream_broken"}, alive.reg) >= 1
	}, 3*time.Second)
	redistest.Eventually(t, c.settled, 3*time.Second)
}
