package worker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/valorjj/llm-gateway/internal/backend"
	"github.com/valorjj/llm-gateway/internal/mockllm"
	"github.com/valorjj/llm-gateway/internal/queue"
	"github.com/valorjj/llm-gateway/internal/redistest"
	"github.com/valorjj/llm-gateway/internal/reply"
	"github.com/valorjj/llm-gateway/internal/slots"
)

// mock is a mockllm server behind httptest. While gate is closed-over true the
// first-byte delay blocks until the client goes away.
type mock struct {
	srv   *httptest.Server
	reg   *prometheus.Registry
	block chan struct{} // nil: no blocking; otherwise waits until closed or ctx done
}

func newMock(t *testing.T, perTokenMS int, blocked bool) *mock {
	t.Helper()
	m := &mock{reg: prometheus.NewRegistry()}
	if blocked {
		m.block = make(chan struct{})
	}
	wait := func(ctx context.Context, d time.Duration) error {
		if m.block != nil && d == 0 {
			select {
			case <-m.block:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if d <= 0 {
			return ctx.Err()
		}
		tm := time.NewTimer(d)
		defer tm.Stop()
		select {
		case <-tm.C:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s, err := mockllm.New(mockllm.Config{Model: "m", PerTokenMS: perTokenMS, MaxConcurrency: 8}, m.reg, mockllm.WithWait(wait))
	if err != nil {
		t.Fatal(err)
	}
	m.srv = httptest.NewServer(s.Handler())
	t.Cleanup(func() {
		if m.block != nil {
			select {
			case <-m.block:
			default:
				close(m.block)
			}
		}
		m.srv.Close()
	})
	return m
}

func (m *mock) fault(t *testing.T, body string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPut, m.srv.URL+"/admin/fault", strings.NewReader(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("fault %s: %v %v", body, resp, err)
	}
	_ = resp.Body.Close()
}

func (m *mock) inflight(t *testing.T) float64 { return metric(t, m.reg, "llmgw_mock_inflight", nil) }
func (m *mock) requests(t *testing.T) float64 {
	return metric(t, m.reg, "llmgw_mock_requests_total", nil)
}

// menv wires a worker environment to mock backends; the first is tier 1.
type menv struct {
	*env
	mocks map[string]*mock
}

func newMenv(t *testing.T, limit int, mocks ...*mock) *menv {
	t.Helper()
	e := newEnv(t, limit) // no fakes; backends are added below
	me := &menv{env: e, mocks: map[string]*mock{}}
	for i, m := range mocks {
		name := string(rune('A' + i))
		tier := 1
		if i > 0 {
			tier = 2
		}
		me.mocks[name] = m
		e.backs = append(e.backs, backend.Backend{Name: name, URL: m.srv.URL, Model: "m", Tier: tier, MaxConcurrency: limit})
	}
	return me
}

const chatBody = `{"model":"gw-model","stream":true,"messages":[{"role":"user","content":"hi"}]}`

// jobOpts tune submitJob.
type jobOpts struct {
	stream        bool
	cancelFirst   bool
	version       int
	deadline      time.Duration
	noRegisterAny bool
}

// submitJob enqueues a job; stream jobs register a stream waiter.
func (e *menv) submitJob(jo jobOpts) (string, <-chan reply.Reply) {
	e.t.Helper()
	id := randID()
	var ch <-chan reply.Reply
	var cancel func()
	if jo.stream {
		ch, cancel = e.disp.RegisterStream(id, 256)
	} else {
		ch, cancel = e.disp.Register(id)
	}
	e.t.Cleanup(cancel)
	if jo.deadline == 0 {
		jo.deadline = 30 * time.Second
	}
	if jo.cancelFirst {
		if err := reply.SetCancel(context.Background(), e.rdb, e.prefix, id, time.Minute); err != nil {
			e.t.Fatal(err)
		}
	}
	now := time.Now()
	body := chatBody
	if !jo.stream {
		body = `{"model":"gw-model","messages":[{"role":"user","content":"hi"}]}`
	}
	err := e.q.Enqueue(context.Background(), queue.Job{
		ID: id, ReplyTo: "gw1", Stream: jo.stream, Version: jo.version,
		DeadlineMS: now.Add(jo.deadline).UnixMilli(), EnqueuedMS: now.UnixMilli(), Body: []byte(body),
	})
	if err != nil {
		e.t.Fatal(err)
	}
	return id, ch
}

// collect reads messages until a terminal one (end, abort, full reply).
func (e *menv) collect(ch <-chan reply.Reply) []reply.Reply {
	e.t.Helper()
	var out []reply.Reply
	for {
		select {
		case r, ok := <-ch:
			if !ok {
				e.t.Fatalf("stream channel closed after %d messages", len(out))
			}
			out = append(out, r)
			if r.Terminal() {
				return out
			}
		case <-time.After(8 * time.Second):
			e.t.Fatalf("no terminal message; got %+v", out)
		}
	}
}

func (e *menv) waitChunks(ch <-chan reply.Reply, n int) []reply.Reply {
	e.t.Helper()
	var out []reply.Reply
	for len(out) < n {
		select {
		case r := <-ch:
			out = append(out, r)
		case <-time.After(8 * time.Second):
			e.t.Fatalf("only %d chunks", len(out))
		}
	}
	return out
}

func (e *menv) quiet(ch <-chan reply.Reply) {
	e.t.Helper()
	select {
	case r := <-ch:
		e.t.Fatalf("unexpected message %+v", r)
	default:
	}
}

func (e *menv) settled(o Options, outcome string) {
	e.t.Helper()
	redistest.Eventually(e.t, func() bool { return jobsOutcome(e.t, o, outcome) == 1 && e.xlen() == 0 }, 5*time.Second)
	for name := range e.mocks {
		if e.zcard(name) != 0 {
			e.t.Fatalf("slot of %s not released", name)
		}
	}
}

func breakerOpened(t *testing.T, o Options, name string) float64 {
	return metric(t, reg(o), "llmgw_worker_breaker_opened_total", map[string]string{"backend": name})
}

func cancelled(t *testing.T, o Options, phase string) float64 {
	return metric(t, reg(o), "llmgw_worker_cancelled_total", map[string]string{"phase": phase})
}

// 2. normal stream
func TestStreamDelivered(t *testing.T) {
	e := newMenv(t, 4, newMock(t, 0, false), newMock(t, 0, false))
	o := e.opts(nil)
	e.start(o)
	id, ch := e.submitJob(jobOpts{stream: true})
	msgs := e.collect(ch)
	last := msgs[len(msgs)-1]
	n := len(msgs) - 1
	if n < 3 || last.Kind != reply.KindEnd || last.Seq != int64(n) {
		t.Fatalf("messages %+v", msgs)
	}
	for i, m := range msgs[:n] {
		if m.Kind != reply.KindChunk || m.Seq != int64(i) || m.Epoch != 1 || m.Chunk == "" {
			t.Fatalf("msg %d = %+v", i, m)
		}
	}
	if msgs[0].Backend != "A" || msgs[0].Attempts != 1 || msgs[1].Backend != "" {
		t.Fatalf("first/second = %+v / %+v", msgs[0], msgs[1])
	}
	started, err := reply.StreamStarted(context.Background(), e.rdb, e.prefix, id)
	if err != nil || !started {
		t.Fatalf("marker: %v %v", started, err)
	}
	e.settled(o, "ok")
	if v := metric(t, reg(o), "llmgw_worker_stream_chunks_total", map[string]string{"backend": "A"}); v != float64(n) {
		t.Fatalf("chunks_total = %v, want %d", v, n)
	}
	if v := metric(t, reg(o), "llmgw_worker_stream_redis_pushes_total", nil); v != float64(n+1) {
		t.Fatalf("pushes = %v", v)
	}
	if v := metric(t, reg(o), "llmgw_worker_stream_ttft_seconds", map[string]string{"backend": "A"}); v != 1 {
		t.Fatalf("ttft samples = %v", v)
	}
}

// 3. fallback before the first chunk
func TestStreamFallbackBeforeFirstChunk(t *testing.T) {
	a, b := newMock(t, 0, false), newMock(t, 0, false)
	a.fault(t, `{"fail_rate":1}`)
	e := newMenv(t, 4, a, b)
	o := e.opts(nil)
	e.start(o)
	_, ch := e.submitJob(jobOpts{stream: true})
	msgs := e.collect(ch)
	if msgs[0].Backend != "B" || msgs[0].Attempts != 2 || msgs[len(msgs)-1].Kind != reply.KindEnd {
		t.Fatalf("messages %+v", msgs)
	}
	e.settled(o, "ok")
}

// 4. broken after the first chunks: abort, no fallback, breaker counts it
func TestStreamBreaksAfterChunks(t *testing.T) {
	a, b := newMock(t, 0, false), newMock(t, 0, false)
	a.fault(t, `{"stream_break_after":2}`)
	e := newMenv(t, 4, a, b)
	o := e.opts(func(o *Options) { o.BreakerFailures = 1 })
	e.start(o)
	_, ch := e.submitJob(jobOpts{stream: true})
	msgs := e.collect(ch)
	if len(msgs) != 3 || msgs[0].Kind != reply.KindChunk || msgs[1].Seq != 1 || msgs[2].Kind != reply.KindAbort {
		t.Fatalf("messages %+v", msgs)
	}
	if !strings.Contains(msgs[2].Chunk, "stream_interrupted") {
		t.Fatalf("abort chunk %q", msgs[2].Chunk)
	}
	e.settled(o, "stream_broken")
	if b.requests(t) != 0 {
		t.Fatal("no fallback after the first chunk")
	}
	if v := breakerOpened(t, o, "A"); v != 1 {
		t.Fatalf("breaker opened = %v, want 1", v)
	}
}

// 5. silence after the first chunks: abort, breaker untouched
func TestStreamIdleTimeout(t *testing.T) {
	a := newMock(t, 0, false)
	a.fault(t, `{"stream_stall_after":2}`)
	e := newMenv(t, 4, a)
	o := e.opts(func(o *Options) { o.BreakerFailures = 1; o.StreamIdleTimeout = 200 * time.Millisecond })
	e.start(o)
	_, ch := e.submitJob(jobOpts{stream: true})
	msgs := e.collect(ch)
	if len(msgs) != 3 || msgs[2].Kind != reply.KindAbort {
		t.Fatalf("messages %+v", msgs)
	}
	e.settled(o, "upstream_error")
	if v := breakerOpened(t, o, "A"); v != 0 {
		t.Fatalf("breaker opened = %v, want 0", v)
	}
	redistest.Eventually(t, func() bool { return a.inflight(t) == 0 }, 5*time.Second)
}

// 6a. cancelled while still queued
func TestCancelWhileQueued(t *testing.T) {
	a := newMock(t, 0, false)
	e := newMenv(t, 4, a)
	o := e.opts(nil)
	e.start(o)
	_, ch := e.submitJob(jobOpts{stream: true, cancelFirst: true})
	e.settled(o, "cancelled")
	if cancelled(t, o, "queued") != 1 || a.requests(t) != 0 {
		t.Fatalf("queued cancels = %v, backend requests = %v", cancelled(t, o, "queued"), a.requests(t))
	}
	e.quiet(ch)
}

// 6b. cancelled before the first chunk
func TestCancelBeforeFirstChunk(t *testing.T) {
	a := newMock(t, 0, true)
	e := newMenv(t, 4, a)
	o := e.opts(func(o *Options) { o.BreakerFailures = 1 })
	e.start(o)
	id, ch := e.submitJob(jobOpts{stream: true})
	redistest.Eventually(t, func() bool { return a.inflight(t) == 1 }, 5*time.Second)
	if err := reply.SetCancel(context.Background(), e.rdb, e.prefix, id, time.Minute); err != nil {
		t.Fatal(err)
	}
	e.settled(o, "cancelled")
	redistest.Eventually(t, func() bool { return a.inflight(t) == 0 }, 5*time.Second)
	if cancelled(t, o, "waiting") != 1 || breakerOpened(t, o, "A") != 0 {
		t.Fatalf("waiting cancels = %v", cancelled(t, o, "waiting"))
	}
	e.quiet(ch)
}

// 6c. cancelled while streaming
func TestCancelWhileStreaming(t *testing.T) {
	a := newMock(t, 0, false)
	a.fault(t, `{"stream_stall_after":2}`)
	e := newMenv(t, 4, a)
	o := e.opts(func(o *Options) { o.BreakerFailures = 1; o.StreamIdleTimeout = 2 * time.Second })
	e.start(o)
	id, ch := e.submitJob(jobOpts{stream: true})
	e.waitChunks(ch, 2)
	if err := reply.SetCancel(context.Background(), e.rdb, e.prefix, id, time.Minute); err != nil {
		t.Fatal(err)
	}
	e.settled(o, "cancelled")
	redistest.Eventually(t, func() bool { return a.inflight(t) == 0 }, 5*time.Second)
	if cancelled(t, o, "streaming") != 1 || breakerOpened(t, o, "A") != 0 {
		t.Fatalf("streaming cancels = %v", cancelled(t, o, "streaming"))
	}
	e.quiet(ch) // no abort or end for a client that left
}

// 7. cancel of a non-streaming job
func TestCancelNonStreaming(t *testing.T) {
	a := newMock(t, 0, true)
	e := newMenv(t, 4, a)
	o := e.opts(nil)
	e.start(o)
	id, ch := e.submitJob(jobOpts{})
	redistest.Eventually(t, func() bool { return a.inflight(t) == 1 }, 5*time.Second)
	if err := reply.SetCancel(context.Background(), e.rdb, e.prefix, id, time.Minute); err != nil {
		t.Fatal(err)
	}
	e.settled(o, "cancelled")
	redistest.Eventually(t, func() bool { return a.inflight(t) == 0 }, 5*time.Second)
	e.quiet(ch)
}

// 8. a reclaimed stream that had started is aborted, not regenerated
func TestReclaimedStartedStreamAborts(t *testing.T) {
	a := newMock(t, 0, false)
	e := newMenv(t, 4, a)
	ctx := context.Background()
	if err := e.q.EnsureGroup(ctx); err != nil {
		t.Fatal(err)
	}
	id, ch := e.submitJob(jobOpts{stream: true})
	if err := e.rdb.Set(ctx, e.prefix+"stream:"+id, "1", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	d, err := e.q.Read(ctx, "dead-consumer", time.Second) // never acked: deliveries = 1
	if err != nil || d == nil {
		t.Fatalf("read: %v %v", d, err)
	}
	o := e.opts(nil)
	e.start(o)
	msgs := e.collect(ch)
	if len(msgs) != 1 || msgs[0].Kind != reply.KindAbort || msgs[0].Epoch != 2 {
		t.Fatalf("messages %+v", msgs)
	}
	e.settled(o, "stream_broken")
	if a.requests(t) != 0 {
		t.Fatal("backend must not be called")
	}
}

// 9. the slot lease is renewed for as long as the stream runs
func TestSlotRenewedDuringLongStream(t *testing.T) {
	a := newMock(t, 150, false)
	e := newMenv(t, 1, a)
	lease := 300 * time.Millisecond
	o := e.opts(func(o *Options) { o.SlotLease = lease })
	e.start(o)
	_, ch := e.submitJob(jobOpts{stream: true})
	e.waitChunks(ch, 1)
	probe := slots.New(e.rdb, e.prefix, lease)
	cand := []slots.Candidate{{Name: "A", Tier: 1, Limit: 1}}
	begin := time.Now()
	tick := time.NewTicker(40 * time.Millisecond)
	defer tick.Stop()
	for done := false; !done; {
		select {
		case r := <-ch:
			done = r.Terminal()
		case <-tick.C:
			if _, _, ok, err := probe.Acquire(context.Background(), cand); err != nil || ok {
				t.Fatalf("slot was free during the stream (ok=%v err=%v)", ok, err)
			}
		case <-time.After(8 * time.Second):
			t.Fatal("stream did not end")
		}
	}
	if time.Since(begin) < lease {
		t.Fatalf("stream ended after %v, shorter than the lease; the test proves nothing", time.Since(begin))
	}
	e.settled(o, "ok")
}

// 10. a job from a newer format stays pending
func TestHigherVersionLeftPending(t *testing.T) {
	a := newMock(t, 0, false)
	e := newMenv(t, 4, a)
	o := e.opts(nil)
	e.start(o)
	_, ch := e.submitJob(jobOpts{stream: true, version: queue.JobVersion + 1})
	redistest.Eventually(t, func() bool { return jobsOutcome(t, o, "unsupported_version") >= 1 }, 5*time.Second)
	if e.xlen() != 1 || a.requests(t) != 0 {
		t.Fatalf("xlen = %d, backend requests = %v", e.xlen(), a.requests(t))
	}
	_, pending, err := queue.New(e.rdb, e.prefix).GroupStats(context.Background())
	if err != nil || pending != 1 {
		t.Fatalf("pending = %d err = %v", pending, err)
	}
	e.quiet(ch)
}
