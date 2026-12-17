// Package worker is the processing loop: it reads jobs from the queue only
// while some backend has room, takes a slot on the best tier, calls the
// backend, falls back to others on failure, and pushes the reply. It also
// reclaims jobs of dead workers. See architecture.md §3.2, §3.4, §5, §6.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"github.com/valorjj/llm-gateway/internal/backend"
	"github.com/valorjj/llm-gateway/internal/breaker"
	"github.com/valorjj/llm-gateway/internal/openai"
	"github.com/valorjj/llm-gateway/internal/queue"
	"github.com/valorjj/llm-gateway/internal/reply"
	"github.com/valorjj/llm-gateway/internal/slots"
)

// Chatter calls one backend. *backend.Client implements it.
type Chatter interface {
	Chat(ctx context.Context, b backend.Backend, body []byte) (status int, respBody []byte, err error)
}

// Options configures a Worker. Durations and counts follow architecture.md §8.
type Options struct {
	Redis    redis.UniversalClient
	Prefix   string // Redis key prefix, "llmgw:" in production
	PodName  string
	Backends []backend.Backend
	Client   Chatter // default: backend.NewClient(nil)

	Concurrency    int
	AttemptTimeout time.Duration
	MaxAttempts    int

	BreakerFailures int
	BreakerOpen     time.Duration
	BreakerWindow   time.Duration

	HeartbeatInterval time.Duration
	ClaimMinIdle      time.Duration
	MaxDeliveries     int64
	ReplyTTL          time.Duration

	// Leftover-consumer cleanup (architecture.md §15.6): every ConsumerGCInterval
	// consumers with nothing pending and quiet for ConsumerGCIdle are deleted.
	ConsumerGCInterval time.Duration
	ConsumerGCIdle     time.Duration

	// ShutdownTimeout bounds how long Run waits for in-flight jobs after its
	// context is cancelled. 0 abandons them at once (tests use it to imitate a
	// dead worker); abandoned jobs are left for the reclaim loop of another pod.
	ShutdownTimeout time.Duration

	Registerer prometheus.Registerer // nil: metrics are kept but not exposed
	Logger     *slog.Logger          // nil: slog.Default()
	Now        func() time.Time      // nil: time.Now (job deadlines are wall-clock ms)
}

// slotLeaseMargin is added to AttemptTimeout to get the slot lease (§5).
const slotLeaseMargin = 5 * time.Second

// Validate checks the values and their time relations (§8). It does not need
// a Redis connection, so main can fail fast before dialing.
func (o *Options) Validate() error {
	var errs []error
	chk := func(ok bool, msg string) {
		if !ok {
			errs = append(errs, errors.New(msg))
		}
	}
	chk(len(o.Backends) > 0, "at least one backend is required")
	chk(o.Concurrency >= 1, "WORKER_CONCURRENCY must be >= 1")
	chk(o.AttemptTimeout > 0, "ATTEMPT_TIMEOUT must be > 0")
	chk(o.MaxAttempts >= 1, "MAX_ATTEMPTS must be >= 1")
	chk(o.BreakerFailures >= 1, "BREAKER_FAILURES must be >= 1")
	chk(o.BreakerOpen > 0, "BREAKER_OPEN must be > 0")
	chk(o.BreakerWindow > 0, "BREAKER_WINDOW must be > 0")
	chk(o.HeartbeatInterval > 0, "HEARTBEAT_INTERVAL must be > 0")
	chk(o.ClaimMinIdle >= 3*o.HeartbeatInterval, "CLAIM_MIN_IDLE must be >= 3 x HEARTBEAT_INTERVAL")
	chk(o.MaxDeliveries >= 1, "MAX_DELIVERIES must be >= 1")
	chk(o.ReplyTTL > 0, "REPLY_TTL must be > 0")
	chk(o.ConsumerGCInterval > 0, "CONSUMER_GC_INTERVAL must be > 0")
	chk(o.ConsumerGCIdle >= 10*o.ClaimMinIdle, "CONSUMER_GC_IDLE must be >= 10 x CLAIM_MIN_IDLE")
	chk(o.ShutdownTimeout >= 0, "SHUTDOWN_TIMEOUT must be >= 0")
	return errors.Join(errs...)
}

type metrics struct {
	jobs          *prometheus.CounterVec
	queueWait     prometheus.Histogram
	capacityWaits prometheus.Counter
	backendReqs   *prometheus.CounterVec
	backendDur    *prometheus.HistogramVec
	fallbacks     *prometheus.CounterVec
	breakerOpened *prometheus.CounterVec
	reclaimed     prometheus.Counter
	consDeleted   prometheus.Counter
	inflight      prometheus.Gauge
}

func newMetrics(reg prometheus.Registerer) *metrics {
	m := &metrics{
		jobs: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_worker_jobs_total", Help: "Jobs finished, by outcome."}, []string{"outcome"}),
		queueWait: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "llmgw_worker_queue_wait_seconds", Help: "Time from enqueue to read.",
			Buckets: []float64{.01, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60}}),
		capacityWaits: prometheus.NewCounter(prometheus.CounterOpts{Name: "llmgw_worker_capacity_waits_total", Help: "Times work was held back because no backend had room."}),
		backendReqs:   prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_worker_backend_requests_total", Help: "Backend calls by result."}, []string{"backend", "result"}),
		backendDur: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "llmgw_worker_backend_duration_seconds", Help: "Backend call duration.",
			Buckets: []float64{.01, .05, .1, .25, .5, 1, 2.5, 5, 10, 30}}, []string{"backend"}),
		fallbacks:     prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_worker_fallbacks_total", Help: "Retries on another backend."}, []string{"from", "to"}),
		breakerOpened: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_worker_breaker_opened_total", Help: "Circuit breaker openings caused by this worker."}, []string{"backend"}),
		reclaimed:     prometheus.NewCounter(prometheus.CounterOpts{Name: "llmgw_worker_reclaimed_total", Help: "Jobs taken over from dead workers."}),
		consDeleted:   prometheus.NewCounter(prometheus.CounterOpts{Name: "llmgw_worker_consumers_deleted_total", Help: "Leftover empty consumers removed."}),
		inflight:      prometheus.NewGauge(prometheus.GaugeOpts{Name: "llmgw_worker_inflight", Help: "Jobs being processed now."}),
	}
	if reg != nil {
		reg.MustRegister(m.jobs, m.queueWait, m.capacityWaits, m.backendReqs, m.backendDur, m.fallbacks, m.breakerOpened, m.reclaimed, m.consDeleted, m.inflight)
	}
	return m
}

// Worker runs the processing and reclaim loops.
type Worker struct {
	o      Options
	log    *slog.Logger
	now    func() time.Time
	q      *queue.Queue
	slots  *slots.Slots
	br     *breaker.Breaker
	m      *metrics
	names  []string
	cands  []slots.Candidate // all backends, in configuration order
	byName map[string]backend.Backend
}

// New validates o and builds a Worker.
func New(o Options) (*Worker, error) {
	if o.Redis == nil {
		return nil, errors.New("worker: Redis client is required")
	}
	if err := o.Validate(); err != nil {
		return nil, fmt.Errorf("worker: %w", err)
	}
	if o.Client == nil {
		o.Client = backend.NewClient(nil)
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	w := &Worker{
		o:      o,
		log:    o.Logger,
		now:    o.Now,
		q:      queue.New(o.Redis, o.Prefix),
		slots:  slots.New(o.Redis, o.Prefix, o.AttemptTimeout+slotLeaseMargin),
		br:     breaker.New(o.Redis, o.Prefix, o.BreakerFailures, o.BreakerOpen, o.BreakerWindow),
		m:      newMetrics(o.Registerer),
		byName: map[string]backend.Backend{},
	}
	for _, b := range o.Backends {
		w.names = append(w.names, b.Name)
		w.cands = append(w.cands, slots.Candidate{Name: b.Name, Tier: b.Tier, Limit: b.MaxConcurrency})
		w.byName[b.Name] = b
	}
	if o.Registerer != nil {
		o.Registerer.MustRegister(&breakerCollector{br: w.br, names: w.names,
			desc: prometheus.NewDesc("llmgw_worker_breaker_open", "1 while the backend's circuit is open.", []string{"backend"}, nil)})
	}
	return w, nil
}

// Run processes jobs until ctx is cancelled, then shuts down gracefully:
// stop reading, wait for in-flight jobs up to ShutdownTimeout, abandon the
// rest, and delete consumers that have nothing pending.
func (w *Worker) Run(ctx context.Context) error {
	if err := w.q.EnsureGroup(ctx); err != nil {
		return fmt.Errorf("worker: ensure group: %w", err)
	}
	// workCtx outlives ctx so in-flight jobs can finish; cancelling it abandons them.
	workCtx, abandon := context.WithCancel(context.WithoutCancel(ctx))
	defer abandon()

	reclaimName := w.o.PodName + "-reclaim"
	consumers := []string{reclaimName}
	var wg sync.WaitGroup
	for i := 0; i < w.o.Concurrency; i++ {
		name := fmt.Sprintf("%s-%d", w.o.PodName, i)
		consumers = append(consumers, name)
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.loop(ctx, workCtx, name)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		w.reclaimLoop(ctx, workCtx, reclaimName)
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		w.gcLoop(ctx, consumers)
	}()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	<-ctx.Done()
	w.log.Info("worker shutting down", "timeout", w.o.ShutdownTimeout.String())
	if w.o.ShutdownTimeout > 0 {
		t := time.NewTimer(w.o.ShutdownTimeout)
		select {
		case <-done:
		case <-t.C:
			w.log.Warn("shutdown timeout, abandoning in-flight jobs")
		}
		t.Stop()
	}
	abandon()
	<-done

	dctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, c := range consumers {
		if _, err := w.q.DeleteConsumer(dctx, c); err != nil {
			w.log.Warn("delete consumer", "consumer", c, "error", err)
		}
	}
	return nil
}

// backoff is the 50ms→200ms jittered wait used when no slot is free.
type backoff struct{ cur time.Duration }

const (
	backoffMin = 50 * time.Millisecond
	backoffMax = 200 * time.Millisecond
)

func (b *backoff) next() time.Duration {
	if b.cur == 0 {
		b.cur = backoffMin
	} else if b.cur *= 2; b.cur > backoffMax {
		b.cur = backoffMax
	}
	half := b.cur / 2
	return half + rand.N(half+1)
}

func (b *backoff) reset() { b.cur = 0 }

// sleep waits d or until ctx ends.
func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// closedCandidates returns the configured backends whose breaker is closed.
func (w *Worker) closedCandidates(ctx context.Context) ([]slots.Candidate, error) {
	open, err := w.br.Open(ctx, w.names)
	if err != nil {
		return nil, err
	}
	out := make([]slots.Candidate, 0, len(w.cands))
	for _, c := range w.cands {
		if !open[c.Name] {
			out = append(out, c)
		}
	}
	return out, nil
}

// hasRoom is §3.2 step 1: true when a job may be read. With every breaker
// open there is nothing to wait for, so the job is read and failed fast (502).
func (w *Worker) hasRoom(ctx context.Context) bool {
	cands, err := w.closedCandidates(ctx)
	if err != nil {
		if ctx.Err() == nil {
			w.log.Warn("breaker check failed", "error", err)
		}
		return false
	}
	if len(cands) == 0 {
		return true
	}
	ok, err := w.slots.HasCapacity(ctx, cands)
	if err != nil {
		if ctx.Err() == nil {
			w.log.Warn("capacity check failed", "error", err)
		}
		return false
	}
	return ok
}

func (w *Worker) loop(readCtx, workCtx context.Context, consumer string) {
	var bo backoff
	for readCtx.Err() == nil {
		if !w.hasRoom(readCtx) {
			if readCtx.Err() != nil {
				return
			}
			w.m.capacityWaits.Inc()
			sleep(readCtx, bo.next())
			continue
		}
		bo.reset()
		d, err := w.q.Read(readCtx, consumer, time.Second)
		if err != nil {
			if readCtx.Err() != nil {
				return
			}
			w.log.Warn("queue read failed", "consumer", consumer, "error", err)
			sleep(readCtx, time.Second)
			continue
		}
		if d == nil {
			continue
		}
		w.process(workCtx, consumer, d)
	}
}

func (w *Worker) reclaimLoop(readCtx, workCtx context.Context, consumer string) {
	every := w.o.ClaimMinIdle / 3
	for readCtx.Err() == nil {
		if w.hasRoom(readCtx) {
			d, err := w.q.Reclaim(readCtx, consumer, w.o.ClaimMinIdle)
			switch {
			case errors.Is(err, queue.ErrBadEntry):
				w.log.Warn("dropped unreadable queue entry", "error", err)
				continue
			case err != nil:
				if readCtx.Err() == nil {
					w.log.Warn("reclaim failed", "error", err)
				}
			case d != nil:
				w.m.reclaimed.Inc()
				w.log.Info("reclaimed job", "request_id", d.Job.ID, "deliveries", d.Deliveries)
				w.process(workCtx, consumer, d)
				continue // there may be more
			}
		}
		sleep(readCtx, every)
	}
}

// outcome labels for llmgw_worker_jobs_total.
const (
	outOK          = "ok"
	outUpstream    = "upstream_error"
	outClientError = "client_error"
	outNoBackend   = "no_backend"
	outExpired     = "expired"
	outPoisoned    = "poisoned"
	outAbandoned   = "abandoned"
)

// process handles one delivered job from the heartbeat start to Done.
func (w *Worker) process(ctx context.Context, consumer string, d *queue.Delivery) {
	w.m.inflight.Inc()
	defer w.m.inflight.Dec()
	jobCtx, cancel := context.WithCancel(ctx)
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		w.heartbeat(jobCtx, cancel, consumer, d)
	}()
	rep, outcome := w.handle(jobCtx, d)
	cancel()
	<-hbDone

	if outcome == outAbandoned {
		w.m.jobs.WithLabelValues(outAbandoned).Inc()
		return
	}
	// Once the result is decided, the reply and Done must not be cut short.
	fin, fcancel := w.bg(ctx)
	defer fcancel()
	if rep != nil {
		if err := reply.Push(fin, w.o.Redis, w.o.Prefix, d.Job.ReplyTo, *rep, w.o.ReplyTTL); err != nil {
			// Leave the entry pending: the heartbeat has stopped, so it is reclaimed and retried.
			w.log.Error("reply push failed", "request_id", d.Job.ID, "error", err)
			w.m.jobs.WithLabelValues(outAbandoned).Inc()
			return
		}
	}
	if err := w.q.Done(fin, d); err != nil {
		w.log.Error("queue done failed", "request_id", d.Job.ID, "error", err)
	}
	w.m.jobs.WithLabelValues(outcome).Inc()
}

// heartbeat keeps the entry ours; if another worker took it, the job is
// cancelled and nothing more is sent for it.
func (w *Worker) heartbeat(ctx context.Context, cancel context.CancelFunc, consumer string, d *queue.Delivery) {
	t := time.NewTicker(w.o.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			owned, err := w.q.Heartbeat(ctx, consumer, d)
			if err != nil {
				if ctx.Err() == nil {
					w.log.Warn("heartbeat failed", "request_id", d.Job.ID, "error", err)
				}
				continue
			}
			if !owned {
				w.log.Warn("job taken over by another worker", "request_id", d.Job.ID)
				cancel()
				return
			}
		}
	}
}

func failReply(d *queue.Delivery, status int, errType, msg, backendName string, attempts int) *reply.Reply {
	body, _ := json.Marshal(openai.ErrorBody{Error: openai.ErrorDetail{Message: msg, Type: errType}}) //nolint:errcheck // fixed shape
	return &reply.Reply{ID: d.Job.ID, Status: status, Body: body, Backend: backendName, Attempts: attempts}
}

// handle runs §3.2 steps 4–5 and returns the reply to push (nil for none) and
// the outcome label.
func (w *Worker) handle(ctx context.Context, d *queue.Delivery) (*reply.Reply, string) {
	job := d.Job
	if job.EnqueuedMS > 0 {
		w.m.queueWait.Observe(float64(w.now().UnixMilli()-job.EnqueuedMS) / 1000)
	}
	if d.Deliveries > w.o.MaxDeliveries {
		return failReply(d, 502, "upstream_unavailable", "request could not be processed", "", 0), outPoisoned
	}
	deadline := time.UnixMilli(job.DeadlineMS)
	tried := map[string]bool{}
	attempts := 0
	prev := ""
	var bo backoff
	for {
		if ctx.Err() != nil {
			return nil, outAbandoned
		}
		remaining := deadline.Sub(w.now())
		if remaining <= 0 {
			return nil, outExpired // the gateway has already answered 504
		}
		if attempts >= w.o.MaxAttempts {
			return failReply(d, 502, "upstream_unavailable", "all backend attempts failed", prev, attempts), outUpstream
		}
		closed, err := w.closedCandidates(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil, outAbandoned
			}
			w.log.Warn("breaker check failed", "request_id", job.ID, "error", err)
			sleep(ctx, bo.next())
			continue
		}
		avail := make([]slots.Candidate, 0, len(closed))
		for _, c := range closed {
			if !tried[c.Name] {
				avail = append(avail, c)
			}
		}
		if len(avail) == 0 { // §3.2-5: nothing left to try, answer now
			out := outUpstream
			if attempts == 0 {
				out = outNoBackend
			}
			return failReply(d, 502, "upstream_unavailable", "no backend available", prev, attempts), out
		}
		name, token, ok, err := w.slots.Acquire(ctx, avail)
		if err != nil && ctx.Err() != nil {
			return nil, outAbandoned
		}
		if err != nil {
			w.log.Warn("slot acquire failed", "request_id", job.ID, "error", err)
		}
		if !ok {
			w.m.capacityWaits.Inc()
			sleep(ctx, min(bo.next(), remaining))
			continue
		}
		bo.reset()
		if prev != "" {
			w.m.fallbacks.WithLabelValues(prev, name).Inc()
		}
		timeout := min(w.o.AttemptTimeout, remaining)
		actx, acancel := context.WithTimeout(ctx, timeout)
		start := w.now()
		status, body, cerr := w.o.Client.Chat(actx, w.byName[name], job.Body)
		acancel()
		w.m.backendDur.WithLabelValues(name).Observe(w.now().Sub(start).Seconds())
		w.release(ctx, name, token)
		attempts++
		tried[name] = true
		prev = name

		if ctx.Err() != nil {
			return nil, outAbandoned
		}
		if errors.Is(cerr, backend.ErrBadBody) {
			return failReply(d, 400, "invalid_request_error", "request body is not a JSON object", "", attempts), outClientError
		}
		res := backend.Classify(status, cerr)
		w.m.backendReqs.WithLabelValues(name, res.String()).Inc()
		switch res {
		case backend.OK:
			w.success(ctx, name)
			return &reply.Reply{ID: job.ID, Status: status, Body: body, Backend: name, Attempts: attempts}, outOK
		case backend.ClientError:
			w.success(ctx, name) // the backend is alive
			return &reply.Reply{ID: job.ID, Status: status, Body: body, Backend: name, Attempts: attempts}, outClientError
		case backend.Busy:
			// saturated, not broken: the breaker is not told
		default: // Error, Timeout
			// A timeout caused by the job's own deadline says nothing about the backend.
			deadlineCut := res == backend.Timeout && timeout == remaining && timeout < w.o.AttemptTimeout
			if !deadlineCut {
				w.fail(ctx, name)
			}
		}
	}
}

// bg gives Redis bookkeeping a context that survives the job context ending.
func (w *Worker) bg(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
}

func (w *Worker) release(ctx context.Context, name, token string) {
	c, cancel := w.bg(ctx)
	defer cancel()
	if err := w.slots.Release(c, name, token); err != nil {
		w.log.Warn("slot release failed", "backend", name, "error", err)
	}
}

func (w *Worker) success(ctx context.Context, name string) {
	c, cancel := w.bg(ctx)
	defer cancel()
	if err := w.br.Success(c, name); err != nil {
		w.log.Warn("breaker success failed", "backend", name, "error", err)
	}
}

func (w *Worker) fail(ctx context.Context, name string) {
	c, cancel := w.bg(ctx)
	defer cancel()
	opened, err := w.br.Fail(c, name)
	if err != nil {
		w.log.Warn("breaker fail failed", "backend", name, "error", err)
		return
	}
	if opened {
		w.m.breakerOpened.WithLabelValues(name).Inc()
		w.log.Warn("circuit opened", "backend", name)
	}
}

// gcLoop periodically removes leftover consumers (§15.6). Run starts it with
// the names this worker owns, which are never touched.
func (w *Worker) gcLoop(ctx context.Context, own []string) {
	t := time.NewTicker(w.o.ConsumerGCInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			w.gcOnce(ctx, own)
		}
	}
}

func (w *Worker) gcOnce(ctx context.Context, own []string) {
	c, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	names, err := w.q.IdleConsumers(c, w.o.ConsumerGCIdle)
	if err != nil {
		if ctx.Err() == nil {
			w.log.Warn("list idle consumers failed", "error", err)
		}
		return
	}
	for _, n := range names {
		if slices.Contains(own, n) {
			continue
		}
		ok, err := w.q.DeleteConsumer(c, n)
		if err != nil {
			if ctx.Err() == nil {
				w.log.Warn("delete leftover consumer failed", "consumer", n, "error", err)
			}
			continue
		}
		if ok {
			w.m.consDeleted.Inc()
			w.log.Info("deleted leftover consumer", "consumer", n)
		}
	}
}

// breakerCollector reads circuit state at scrape time; on failure it emits nothing.
type breakerCollector struct {
	br    *breaker.Breaker
	names []string
	desc  *prometheus.Desc
}

func (c *breakerCollector) Describe(ch chan<- *prometheus.Desc) { ch <- c.desc }

func (c *breakerCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	open, err := c.br.Open(ctx, c.names)
	if err != nil {
		return
	}
	for _, n := range c.names {
		v := 0.0
		if open[n] {
			v = 1
		}
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, v, n)
	}
}
