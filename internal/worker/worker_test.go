package worker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"github.com/valorjj/llm-gateway/internal/backend"
	"github.com/valorjj/llm-gateway/internal/queue"
	"github.com/valorjj/llm-gateway/internal/redistest"
	"github.com/valorjj/llm-gateway/internal/reply"
)

// fake is an httptest backend that counts calls, answers with a fixed status
// and can hold the first `hold` calls until release is closed or the client
// goes away.
type fake struct {
	srv     *httptest.Server
	calls   atomic.Int64
	status  atomic.Int64
	hold    atomic.Int64
	entered chan struct{}
	release chan struct{}
	models  chan string
}

func newFake(t *testing.T, status int) *fake {
	t.Helper()
	f := &fake{entered: make(chan struct{}, 100), release: make(chan struct{}), models: make(chan string, 100)}
	f.status.Store(int64(status))
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.calls.Add(1)
		b, _ := io.ReadAll(r.Body)
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		if s, ok := m["model"].(string); ok {
			f.models <- s
		}
		f.entered <- struct{}{}
		if f.hold.Add(-1) >= 0 {
			select {
			case <-f.release:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(int(f.status.Load()))
		_, _ = w.Write([]byte(`{"id":"chatcmpl-fake","model":"upstream"}`))
	}))
	t.Cleanup(func() {
		select {
		case <-f.release:
		default:
			close(f.release)
		}
		f.srv.Close()
	})
	return f
}

func (f *fake) holdFirst(n int) { f.hold.Store(int64(n)) }

func (f *fake) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-f.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("backend was not called")
	}
}

type spec struct {
	name   string
	status int
}

type env struct {
	t       *testing.T
	rdb     *redis.Client
	prefix  string
	disp    *reply.Dispatcher
	q       *queue.Queue
	backs   []backend.Backend
	fakes   map[string]*fake
	httpc   *http.Client
	baseGor int
}

// newEnv builds one fake per spec; the first is tier 1, the others tier 2.
func newEnv(t *testing.T, limit int, specs ...spec) *env {
	t.Helper()
	rdb, prefix := redistest.New(t)
	e := &env{t: t, rdb: rdb, prefix: prefix, fakes: map[string]*fake{}}
	for i, s := range specs {
		fk := newFake(t, s.status)
		e.fakes[s.name] = fk
		tier := 1
		if i > 0 {
			tier = 2
		}
		e.backs = append(e.backs, backend.Backend{Name: s.name, URL: fk.srv.URL, Model: "real-" + s.name, Tier: tier, MaxConcurrency: limit})
	}
	e.q = queue.New(rdb, prefix)
	e.httpc = &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	e.disp = reply.NewDispatcher(rdb, prefix, "gw1", prometheus.NewRegistry())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = e.disp.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	redistest.Eventually(t, e.disp.Ready, 5*time.Second)
	e.baseGor = runtime.NumGoroutine()
	return e
}

func ab(statusA, statusB int) []spec { return []spec{{"A", statusA}, {"B", statusB}} }

func (e *env) opts(mut func(*Options)) Options {
	o := Options{
		Redis: e.rdb, Prefix: e.prefix, PodName: "w1", Backends: e.backs,
		Client:      backend.NewClient(e.httpc),
		Concurrency: 4, AttemptTimeout: 2 * time.Second, MaxAttempts: 3,
		BreakerFailures: 5, BreakerOpen: 10 * time.Second, BreakerWindow: time.Minute,
		HeartbeatInterval: 50 * time.Millisecond, ClaimMinIdle: 300 * time.Millisecond,
		MaxDeliveries: 3, ReplyTTL: time.Minute, ConsumerGCInterval: time.Minute, ConsumerGCIdle: time.Hour, ShutdownTimeout: 10 * time.Second,
		StreamIdleTimeout: time.Second, StreamMaxDuration: 3 * time.Second, SlotLease: 2 * time.Second, CancelPollInterval: 50 * time.Millisecond,
		Registerer: prometheus.NewRegistry(),
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if mut != nil {
		mut(&o)
	}
	return o
}

// start runs a worker; stop cancels it and waits for Run to return.
func (e *env) start(o Options) (stop func(), done <-chan error) {
	e.t.Helper()
	w, err := New(o)
	if err != nil {
		e.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- w.Run(ctx) }()
	var stopped atomic.Bool
	stop = func() {
		cancel()
		if stopped.CompareAndSwap(false, true) {
			select {
			case <-errc:
			case <-time.After(10 * time.Second):
				e.t.Error("worker Run did not return")
			}
		}
	}
	e.t.Cleanup(stop)
	return stop, errc
}

func randID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// submit enqueues a job and returns its reply channel.
func (e *env) submit(deadline time.Duration) <-chan reply.Reply {
	e.t.Helper()
	id := randID()
	ch, cancel := e.disp.Register(id)
	e.t.Cleanup(cancel)
	now := time.Now()
	err := e.q.Enqueue(context.Background(), queue.Job{
		ID: id, ReplyTo: "gw1", DeadlineMS: now.Add(deadline).UnixMilli(), EnqueuedMS: now.UnixMilli(),
		Body: []byte(`{"model":"gw-model","messages":[{"role":"user","content":"hi"}]}`),
	})
	if err != nil {
		e.t.Fatal(err)
	}
	return ch
}

func (e *env) await(ch <-chan reply.Reply) reply.Reply {
	e.t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(8 * time.Second):
		e.t.Fatal("no reply")
		return reply.Reply{}
	}
}

func (e *env) do(deadline time.Duration) reply.Reply {
	e.t.Helper()
	return e.await(e.submit(deadline))
}

func (e *env) xlen() int64 {
	n, _ := e.rdb.XLen(context.Background(), e.prefix+"jobs").Result()
	return n
}

func (e *env) zcard(name string) int64 {
	n, _ := e.rdb.ZCard(context.Background(), e.prefix+"slots:"+name).Result()
	return n
}

func (e *env) exists(key string) bool {
	n, _ := e.rdb.Exists(context.Background(), e.prefix+key).Result()
	return n > 0
}

// metric sums a counter (or histogram sample count) over series whose labels include want.
func metric(t *testing.T, reg *prometheus.Registry, name string, want map[string]string) float64 {
	t.Helper()
	fams, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var sum float64
	for _, f := range fams {
		if f.GetName() != name {
			continue
		}
	next:
		for _, m := range f.GetMetric() {
			for k, v := range want {
				ok := false
				for _, l := range m.GetLabel() {
					if l.GetName() == k && l.GetValue() == v {
						ok = true
					}
				}
				if !ok {
					continue next
				}
			}
			switch {
			case m.GetCounter() != nil:
				sum += m.GetCounter().GetValue()
			case m.GetGauge() != nil:
				sum += m.GetGauge().GetValue()
			case m.GetHistogram() != nil:
				sum += float64(m.GetHistogram().GetSampleCount())
			}
		}
	}
	return sum
}

func reg(o Options) *prometheus.Registry { return o.Registerer.(*prometheus.Registry) }

func jobsOutcome(t *testing.T, o Options, outcome string) float64 {
	return metric(t, reg(o), "llmgw_worker_jobs_total", map[string]string{"outcome": outcome})
}

func errType(t *testing.T, body []byte) string {
	t.Helper()
	var eb struct {
		Error struct{ Type string } `json:"error"`
	}
	if err := json.Unmarshal(body, &eb); err != nil {
		t.Fatalf("body %q: %v", body, err)
	}
	return eb.Error.Type
}

func TestTierPreferenceUnderLowLoad(t *testing.T) {
	e := newEnv(t, 4, ab(200, 200)...)
	e.start(e.opts(nil))
	for i := 0; i < 10; i++ {
		r := e.do(5 * time.Second)
		if r.Status != 200 || r.Backend != "A" {
			t.Fatalf("job %d: %+v", i, r)
		}
	}
	if a, b := e.fakes["A"].calls.Load(), e.fakes["B"].calls.Load(); a != 10 || b != 0 {
		t.Fatalf("calls A=%d B=%d", a, b)
	}
}

func TestNormalReplyCleansUp(t *testing.T) {
	e := newEnv(t, 4, ab(200, 200)...)
	o := e.opts(nil)
	e.start(o)
	r := e.do(5 * time.Second)
	if r.Status != 200 || r.Backend != "A" || r.Attempts != 1 || !strings.Contains(string(r.Body), "chatcmpl-fake") {
		t.Fatalf("reply %+v", r)
	}
	if m := <-e.fakes["A"].models; m != "real-A" {
		t.Fatalf("backend saw model %q", m)
	}
	redistest.Eventually(t, func() bool { return e.xlen() == 0 && e.zcard("A") == 0 }, 5*time.Second)
	redistest.Eventually(t, func() bool { return jobsOutcome(t, o, "ok") == 1 }, 5*time.Second)
}

func TestFallbackOnServerError(t *testing.T) {
	e := newEnv(t, 4, ab(500, 200)...)
	o := e.opts(nil)
	e.start(o)
	r := e.do(5 * time.Second)
	if r.Status != 200 || r.Backend != "B" || r.Attempts != 2 {
		t.Fatalf("reply %+v", r)
	}
	if v := metric(t, reg(o), "llmgw_worker_fallbacks_total", map[string]string{"from": "A", "to": "B"}); v != 1 {
		t.Fatalf("fallbacks = %v", v)
	}
	if !e.exists("cb:fail:A") {
		t.Fatal("A's failure was not counted")
	}
}

func TestBusyRetriesWithoutBreakerCount(t *testing.T) {
	e := newEnv(t, 4, ab(429, 200)...)
	o := e.opts(nil)
	e.start(o)
	r := e.do(5 * time.Second)
	if r.Status != 200 || r.Backend != "B" || r.Attempts != 2 {
		t.Fatalf("reply %+v", r)
	}
	if e.exists("cb:fail:A") {
		t.Fatal("429 must not touch the breaker counter")
	}
	if v := metric(t, reg(o), "llmgw_worker_backend_requests_total", map[string]string{"backend": "A", "result": "busy"}); v != 1 {
		t.Fatalf("busy = %v", v)
	}
}

func TestClientErrorIsPassedThroughAndResetsBreaker(t *testing.T) {
	e := newEnv(t, 4, ab(400, 200)...)
	o := e.opts(nil)
	if err := e.rdb.Set(context.Background(), e.prefix+"cb:fail:A", "2", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	e.start(o)
	r := e.do(5 * time.Second)
	if r.Status != 400 || r.Attempts != 1 || r.Backend != "A" || string(r.Body) != `{"id":"chatcmpl-fake","model":"upstream"}` {
		t.Fatalf("reply %+v", r)
	}
	if e.fakes["B"].calls.Load() != 0 {
		t.Fatal("client error must not be retried")
	}
	redistest.Eventually(t, func() bool { return !e.exists("cb:fail:A") }, 5*time.Second)
	redistest.Eventually(t, func() bool { return jobsOutcome(t, o, "client_error") == 1 }, 5*time.Second)
}

func TestAllFail502(t *testing.T) {
	e := newEnv(t, 4, ab(500, 500)...)
	o := e.opts(nil)
	e.start(o)
	r := e.do(5 * time.Second)
	if r.Status != 502 || errType(t, r.Body) != "upstream_unavailable" {
		t.Fatalf("reply %+v", r)
	}
	if total := e.fakes["A"].calls.Load() + e.fakes["B"].calls.Load(); total > 3 || total < 1 {
		t.Fatalf("total calls = %d", total)
	}
	redistest.Eventually(t, func() bool { return jobsOutcome(t, o, "upstream_error") == 1 }, 5*time.Second)
}

func TestNoCandidateFailsFast(t *testing.T) {
	e := newEnv(t, 4, ab(200, 200)...)
	o := e.opts(nil)
	for _, n := range []string{"A", "B"} {
		if err := e.rdb.Set(context.Background(), e.prefix+"cb:open:"+n, "1", time.Minute).Err(); err != nil {
			t.Fatal(err)
		}
	}
	e.start(o)
	start := time.Now()
	r := e.do(5 * time.Second)
	if r.Status != 502 || errType(t, r.Body) != "upstream_unavailable" {
		t.Fatalf("reply %+v", r)
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("took %v, want fast fail", d)
	}
	if e.fakes["A"].calls.Load()+e.fakes["B"].calls.Load() != 0 {
		t.Fatal("no backend should be called")
	}
	redistest.Eventually(t, func() bool { return jobsOutcome(t, o, "no_backend") == 1 }, 5*time.Second)
}

func TestBreakerOpensAndSkipsBackend(t *testing.T) {
	e := newEnv(t, 4, ab(500, 200)...)
	o := e.opts(func(o *Options) { o.BreakerFailures = 2 })
	e.start(o)
	for i := 0; i < 4; i++ {
		if r := e.do(5 * time.Second); r.Status != 200 || r.Backend != "B" {
			t.Fatalf("job %d: %+v", i, r)
		}
	}
	if n := e.fakes["A"].calls.Load(); n != 2 {
		t.Fatalf("A called %d times, want 2 (breaker opens after 2 failures)", n)
	}
	if v := metric(t, reg(o), "llmgw_worker_breaker_opened_total", map[string]string{"backend": "A"}); v != 1 {
		t.Fatalf("breaker_opened = %v", v)
	}
}

func TestExpiredJobIsDroppedWithoutCall(t *testing.T) {
	e := newEnv(t, 4, ab(200, 200)...)
	o := e.opts(nil)
	e.start(o)
	ch := e.submit(-time.Second)
	redistest.Eventually(t, func() bool { return jobsOutcome(t, o, "expired") == 1 && e.xlen() == 0 }, 5*time.Second)
	if e.fakes["A"].calls.Load()+e.fakes["B"].calls.Load() != 0 {
		t.Fatal("expired job must not call a backend")
	}
	select {
	case r := <-ch:
		t.Fatalf("expired job must not get a reply: %+v", r)
	default:
	}
}

// Worker X holds the only slot with its only goroutine. Worker Y starts after
// that, so none of its loops is already blocked in a read when the slot fills:
// the second job must stay in lag (architecture.md §3.2, ADR-016).
func TestNoRoomMeansJobStaysInLag(t *testing.T) {
	e := newEnv(t, 1, spec{"A", 200})
	e.fakes["A"].holdFirst(1)
	ox := e.opts(func(o *Options) { o.PodName = "x"; o.Concurrency = 1 })
	e.start(ox)
	ch1 := e.submit(30 * time.Second)
	e.fakes["A"].waitEntered(t)

	oy := e.opts(func(o *Options) { o.PodName = "y"; o.Concurrency = 2 })
	e.start(oy)
	ch2 := e.submit(30 * time.Second)
	redistest.Eventually(t, func() bool {
		return metric(t, reg(oy), "llmgw_worker_capacity_waits_total", nil) >= 3
	}, 5*time.Second)
	lag, err := e.q.Lag(context.Background())
	if err != nil || lag != 1 {
		t.Fatalf("lag = %d, %v; want 1", lag, err)
	}
	pend, err := e.rdb.XPending(context.Background(), e.prefix+"jobs", "workers").Result()
	if err != nil || pend.Count != 1 {
		t.Fatalf("pending = %+v, %v; want 1", pend, err)
	}
	close(e.fakes["A"].release)
	if r := e.await(ch1); r.Status != 200 {
		t.Fatalf("first: %+v", r)
	}
	if r := e.await(ch2); r.Status != 200 {
		t.Fatalf("second: %+v", r)
	}
}

func TestReclaimAfterWorkerDies(t *testing.T) {
	e := newEnv(t, 4, ab(200, 200)...)
	e.fakes["A"].holdFirst(1)
	ox := e.opts(func(o *Options) { o.PodName = "x"; o.ShutdownTimeout = 0 })
	stopX, doneX := e.start(ox)
	ch := e.submit(30 * time.Second)
	e.fakes["A"].waitEntered(t)

	oy := e.opts(func(o *Options) { o.PodName = "y" })
	e.start(oy)
	stopX() // "dies": abandons the held job without reply or ack
	_ = doneX

	r := e.await(ch)
	if r.Status != 200 {
		t.Fatalf("reply %+v", r)
	}
	if v := metric(t, reg(oy), "llmgw_worker_reclaimed_total", nil); v != 1 {
		t.Fatalf("reclaimed = %v", v)
	}
	if v := jobsOutcome(t, ox, "abandoned"); v != 1 {
		t.Fatalf("abandoned = %v", v)
	}
	redistest.Eventually(t, func() bool { return e.xlen() == 0 }, 5*time.Second)
}

func TestPoisonedJobGets502(t *testing.T) {
	e := newEnv(t, 4, ab(200, 200)...)
	ctx := context.Background()
	if err := e.q.EnsureGroup(ctx); err != nil {
		t.Fatal(err)
	}
	ch := e.submit(30 * time.Second)
	d, err := e.q.Read(ctx, "dead-consumer", time.Second) // never acked: deliveries = 1
	if err != nil || d == nil {
		t.Fatalf("read: %v %v", d, err)
	}
	oy := e.opts(func(o *Options) { o.MaxDeliveries = 1 })
	e.start(oy)
	r := e.await(ch)
	if r.Status != 502 || errType(t, r.Body) != "upstream_unavailable" {
		t.Fatalf("reply %+v", r)
	}
	if e.fakes["A"].calls.Load()+e.fakes["B"].calls.Load() != 0 {
		t.Fatal("poisoned job must not call a backend")
	}
	redistest.Eventually(t, func() bool { return jobsOutcome(t, oy, "poisoned") == 1 && e.xlen() == 0 }, 5*time.Second)
}

func TestGracefulShutdownWaitsForInflight(t *testing.T) {
	e := newEnv(t, 4, ab(200, 200)...)
	e.fakes["A"].holdFirst(1)
	o := e.opts(func(o *Options) { o.ShutdownTimeout = 10 * time.Second })
	w, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- w.Run(ctx) }()
	ch := e.submit(30 * time.Second)
	e.fakes["A"].waitEntered(t)

	cancel()
	select {
	case <-errc:
		t.Fatal("Run returned while a job was in flight")
	case <-time.After(300 * time.Millisecond):
	}
	close(e.fakes["A"].release)
	if r := e.await(ch); r.Status != 200 {
		t.Fatalf("reply %+v", r)
	}
	select {
	case err := <-errc:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}
	cons, err := e.rdb.XInfoConsumers(context.Background(), e.prefix+"jobs", "workers").Result()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cons {
		if strings.HasPrefix(c.Name, "w1-") {
			t.Fatalf("consumer %s still registered", c.Name)
		}
	}
	redistest.Eventually(t, func() bool { return runtime.NumGoroutine() <= e.baseGor+3 }, 5*time.Second)
}

func TestOptionsValidate(t *testing.T) {
	e := newEnv(t, 4, ab(200, 200)...)
	o := e.opts(func(o *Options) { o.ClaimMinIdle = 100 * time.Millisecond; o.HeartbeatInterval = 50 * time.Millisecond })
	if _, err := New(o); err == nil || !strings.Contains(err.Error(), "CLAIM_MIN_IDLE") {
		t.Fatalf("err = %v", err)
	}
}

func TestOptionsValidateStream(t *testing.T) {
	e := newEnv(t, 4, ab(200, 200)...)
	for name, tc := range map[string]struct {
		mut  func(*Options)
		want string
	}{
		"lease < 2 x heartbeat": {func(o *Options) { o.SlotLease = o.HeartbeatInterval }, "SLOT_LEASE"},
		"max + 5s > shutdown":   {func(o *Options) { o.StreamMaxDuration = 6 * time.Second }, "STREAM_MAX_DURATION"},
		"idle >= max":           {func(o *Options) { o.StreamIdleTimeout = o.StreamMaxDuration }, "STREAM_IDLE_TIMEOUT"},
		"cancel poll zero":      {func(o *Options) { o.CancelPollInterval = 0 }, "CANCEL_POLL_INTERVAL"},
	} {
		if _, err := New(e.opts(tc.mut)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestOptionsValidateGC(t *testing.T) {
	e := newEnv(t, 4, ab(200, 200)...)
	for name, mut := range map[string]func(*Options){
		"idle < 10 x claim": func(o *Options) { o.ConsumerGCIdle = 9 * o.ClaimMinIdle },
		"interval zero":     func(o *Options) { o.ConsumerGCInterval = 0 },
	} {
		if _, err := New(e.opts(mut)); err == nil || !strings.Contains(err.Error(), "CONSUMER_GC") {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestInflightAndBreakerGauges(t *testing.T) {
	e := newEnv(t, 4, ab(500, 200)...)
	e.fakes["B"].holdFirst(1)
	o := e.opts(func(o *Options) { o.BreakerFailures = 1 })
	e.start(o)
	if v := metric(t, reg(o), "llmgw_worker_breaker_open", map[string]string{"backend": "A"}); v != 0 {
		t.Fatalf("breaker_open{A} = %v before any failure", v)
	}
	// A fails once (opens the circuit), then B holds the job.
	ch := e.submit(10 * time.Second)
	e.fakes["B"].waitEntered(t)
	if v := metric(t, reg(o), "llmgw_worker_inflight", nil); v != 1 {
		t.Fatalf("inflight = %v, want 1 while a job is held", v)
	}
	if v := metric(t, reg(o), "llmgw_worker_breaker_open", map[string]string{"backend": "A"}); v != 1 {
		t.Fatalf("breaker_open{A} = %v, want 1", v)
	}
	if v := metric(t, reg(o), "llmgw_worker_breaker_open", map[string]string{"backend": "B"}); v != 0 {
		t.Fatalf("breaker_open{B} = %v, want 0", v)
	}
	close(e.fakes["B"].release)
	if r := e.await(ch); r.Status != 200 {
		t.Fatalf("reply %+v", r)
	}
	redistest.Eventually(t, func() bool {
		return metric(t, reg(o), "llmgw_worker_inflight", nil) == 0
	}, 5*time.Second)
}

// Two ghost consumers (no pending, quiet) are deleted by the cleanup loop; the
// worker's own consumers stay.
func TestConsumerGC(t *testing.T) {
	e := newEnv(t, 4, ab(200, 200)...)
	ctx := context.Background()
	stream := e.prefix + "jobs"
	if err := e.q.EnsureGroup(ctx); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"ghost-1", "ghost-2"} {
		if err := e.rdb.XGroupCreateConsumer(ctx, stream, "workers", n).Err(); err != nil {
			t.Fatal(err)
		}
	}
	o := e.opts(func(o *Options) {
		o.Concurrency = 1
		o.HeartbeatInterval = 20 * time.Millisecond
		o.ClaimMinIdle = 100 * time.Millisecond
		o.ConsumerGCInterval = 50 * time.Millisecond
		o.ConsumerGCIdle = time.Second
	})
	e.start(o)
	names := func() []string {
		cs, err := e.rdb.XInfoConsumers(ctx, stream, "workers").Result()
		if err != nil {
			return nil
		}
		var out []string
		for _, c := range cs {
			out = append(out, c.Name)
		}
		return out
	}
	redistest.Eventually(t, func() bool {
		return metric(t, reg(o), "llmgw_worker_consumers_deleted_total", nil) >= 2
	}, 10*time.Second)
	got := names()
	if slices.Contains(got, "ghost-1") || slices.Contains(got, "ghost-2") || !slices.Contains(got, "w1-0") {
		t.Fatalf("consumers = %v", got)
	}
	if v := metric(t, reg(o), "llmgw_worker_consumers_deleted_total", nil); v != 2 {
		t.Fatalf("deleted = %v, want 2 (own consumers must stay)", v)
	}
}
