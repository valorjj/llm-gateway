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
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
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
	ChatStream(ctx context.Context, b backend.Backend, body []byte) (st *backend.Stream, status int, errBody []byte, err error)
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

	// Streaming (ADR-041 ~ 045). StreamIdleTimeout bounds the silence between
	// chunks, StreamMaxDuration the whole stream (both start counting once the
	// backend call starts / a chunk arrives). SlotLease is how long a slot
	// lives without a Renew; the heartbeat renews it. CancelPollInterval is how
	// often a job looks for its cancel key.
	StreamIdleTimeout  time.Duration
	StreamMaxDuration  time.Duration
	SlotLease          time.Duration
	CancelPollInterval time.Duration

	// Leftover-consumer cleanup (architecture.md §15.6): every ConsumerGCInterval
	// consumers with nothing pending and quiet for ConsumerGCIdle are deleted.
	ConsumerGCInterval time.Duration
	ConsumerGCIdle     time.Duration

	// ShutdownTimeout bounds how long Run waits for in-flight jobs after its
	// context is cancelled. 0 abandons them at once (tests use it to imitate a
	// dead worker); abandoned jobs are left for the reclaim loop of another pod.
	ShutdownTimeout time.Duration

	// Backend choice within a tier (ADR-057 · 067): RoutingMode is RoutingSlots
	// (default, "" too) or RoutingScore; ScoreWeights are a, b, c of the score.
	RoutingMode  string
	ScoreWeights [3]float64

	Registerer prometheus.Registerer // nil: metrics are kept but not exposed
	Logger     *slog.Logger          // nil: slog.Default()
	Now        func() time.Time      // nil: time.Now (job deadlines are wall-clock ms)
}

// Routing modes of Options.RoutingMode (ROUTING_MODE).
const (
	RoutingSlots = "slots"
	RoutingScore = "score"
)

// ParseScoreWeights parses SCORE_WEIGHTS: three comma-separated numbers, each
// finite and >= 0, with a sum > 0.
func ParseScoreWeights(raw string) ([3]float64, error) {
	var w [3]float64
	parts := strings.Split(raw, ",")
	if len(parts) != 3 {
		return w, fmt.Errorf("SCORE_WEIGHTS: want 3 comma-separated numbers, got %d", len(parts))
	}
	for i, p := range parts {
		v, err := strconv.ParseFloat(strings.TrimSpace(p), 64)
		if err != nil {
			return w, fmt.Errorf("SCORE_WEIGHTS: item %d is not a number", i+1)
		}
		w[i] = v
	}
	return w, validWeights(w)
}

func validWeights(w [3]float64) error {
	sum := 0.0
	for i, v := range w {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return fmt.Errorf("SCORE_WEIGHTS: item %d must be finite and >= 0", i+1)
		}
		sum += v
	}
	if math.IsInf(sum, 0) || sum <= 0 {
		return errors.New("SCORE_WEIGHTS: sum must be > 0 and finite")
	}
	return nil
}

// shutdownMargin is the room Validate demands between STREAM_MAX_DURATION and
// SHUTDOWN_TIMEOUT so a stream can end (abort included) before the pod is killed.
const shutdownMargin = 5 * time.Second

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
	chk(o.StreamIdleTimeout > 0, "STREAM_IDLE_TIMEOUT must be > 0")
	chk(o.StreamMaxDuration > 0, "STREAM_MAX_DURATION must be > 0")
	chk(o.StreamIdleTimeout < o.StreamMaxDuration, "STREAM_IDLE_TIMEOUT must be < STREAM_MAX_DURATION")
	chk(o.SlotLease >= 2*o.HeartbeatInterval, "SLOT_LEASE must be >= 2 x HEARTBEAT_INTERVAL")
	chk(o.CancelPollInterval > 0, "CANCEL_POLL_INTERVAL must be > 0")
	switch o.RoutingMode {
	case "", RoutingSlots:
	case RoutingScore:
		if err := validWeights(o.ScoreWeights); err != nil {
			errs = append(errs, err)
		}
	default:
		errs = append(errs, errors.New("ROUTING_MODE must be slots or score"))
	}
	// yagni: ShutdownTimeout 0 means "abandon at once" (tests imitate a dead worker), so no margin is needed.
	chk(o.ShutdownTimeout == 0 || o.StreamMaxDuration+shutdownMargin <= o.ShutdownTimeout, "STREAM_MAX_DURATION + 5s must be <= SHUTDOWN_TIMEOUT")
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
	ttft          *prometheus.HistogramVec
	chunks        *prometheus.CounterVec
	pushes        prometheus.Counter
	cancelled     *prometheus.CounterVec
	picks         *prometheus.CounterVec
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
		ttft: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "llmgw_worker_stream_ttft_seconds", Help: "Backend call start to first stream chunk.",
			Buckets: []float64{.05, .1, .25, .5, 1, 2.5, 5, 10, 20, 30}}, []string{"backend"}),
		chunks:    prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_worker_stream_chunks_total", Help: "Stream chunks pushed."}, []string{"backend"}),
		pushes:    prometheus.NewCounter(prometheus.CounterOpts{Name: "llmgw_worker_stream_redis_pushes_total", Help: "Redis pushes made for streams (chunks, end, abort)."}),
		cancelled: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_worker_cancelled_total", Help: "Jobs stopped because the client left, by phase."}, []string{"phase"}),
		picks:     prometheus.NewCounterVec(prometheus.CounterOpts{Name: "llmgw_worker_picks_total", Help: "Backend choices, by how they were made."}, []string{"backend", "by"}),
	}
	if reg != nil {
		reg.MustRegister(m.jobs, m.queueWait, m.capacityWaits, m.backendReqs, m.backendDur, m.fallbacks, m.breakerOpened, m.reclaimed, m.consDeleted, m.inflight, m.ttft, m.chunks, m.pushes, m.cancelled, m.picks)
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
	var slotOpts []slots.Option
	if o.RoutingMode == RoutingScore {
		slotOpts = append(slotOpts, slots.WithScore(slots.Weights{A: o.ScoreWeights[0], B: o.ScoreWeights[1], C: o.ScoreWeights[2]}))
	}
	w := &Worker{
		o:      o,
		log:    o.Logger,
		now:    o.Now,
		q:      queue.New(o.Redis, o.Prefix),
		slots:  slots.New(o.Redis, o.Prefix, o.SlotLease, slotOpts...),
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

	outCancelled          = "cancelled"
	outStreamBroken       = "stream_broken"
	outUnsupportedVersion = "unsupported_version"
)

// Cancel causes of a job context. Anything else (parent cancelled) means the
// worker is shutting down.
var (
	errCancelled = errors.New("worker: client cancelled the request")
	errLost      = errors.New("worker: job taken over by another worker")
)

// Stream timer causes (request context of one backend stream call).
var (
	errFirstTimeout = errors.New("worker: no first chunk in time")
	errIdle         = errors.New("worker: stream idle")
	errMaxDuration  = errors.New("worker: stream too long")
)

// cancel phases for llmgw_worker_cancelled_total.
const (
	phaseQueued    = "queued"
	phaseWaiting   = "waiting"
	phaseStreaming = "streaming"
)

// held is the slot a job currently holds, shared with the heartbeat so it can
// renew the lease (ADR-043).
type held struct {
	mu          sync.Mutex
	name, token string
}

func (h *held) set(name, token string) { h.mu.Lock(); h.name, h.token = name, token; h.mu.Unlock() }
func (h *held) get() (string, string)  { h.mu.Lock(); defer h.mu.Unlock(); return h.name, h.token }

// process handles one delivered job from the heartbeat start to Done.
func (w *Worker) process(ctx context.Context, consumer string, d *queue.Delivery) {
	if d.Job.Version > queue.JobVersion {
		// A newer gateway wrote this job; leave it pending for a worker that
		// understands it (ADR-049). No heartbeat, so it stays reclaimable.
		w.log.Warn("job has unsupported version, left pending", "request_id", d.Job.ID, "version", d.Job.Version)
		w.m.jobs.WithLabelValues(outUnsupportedVersion).Inc()
		return
	}
	w.m.inflight.Inc()
	defer w.m.inflight.Dec()
	jobCtx, cancel := context.WithCancelCause(ctx)
	h := &held{}
	var bg sync.WaitGroup
	bg.Add(2)
	go func() {
		defer bg.Done()
		w.heartbeat(jobCtx, cancel, consumer, d, h)
	}()
	go func() {
		defer bg.Done()
		w.watchCancel(jobCtx, cancel, d)
	}()
	rep, outcome := w.handle(jobCtx, d, h)
	cancel(nil)
	bg.Wait()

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

// heartbeat keeps the entry ours and the held slot alive; if another worker
// took the entry, the job is cancelled (errLost) and nothing more is sent for it.
func (w *Worker) heartbeat(ctx context.Context, cancel context.CancelCauseFunc, consumer string, d *queue.Delivery, h *held) {
	t := time.NewTicker(w.o.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if name, token := h.get(); token != "" {
				ok, err := w.slots.Renew(ctx, name, token)
				switch {
				case err != nil:
					if ctx.Err() == nil {
						w.log.Warn("slot renew failed", "request_id", d.Job.ID, "backend", name, "error", err)
					}
				case !ok && ctx.Err() == nil:
					w.log.Warn("slot lease lost", "request_id", d.Job.ID, "backend", name)
				}
			}
			owned, err := w.q.Heartbeat(ctx, consumer, d)
			if err != nil {
				if ctx.Err() == nil {
					w.log.Warn("heartbeat failed", "request_id", d.Job.ID, "error", err)
				}
				continue
			}
			if !owned {
				w.log.Warn("job taken over by another worker", "request_id", d.Job.ID)
				cancel(errLost)
				return
			}
		}
	}
}

// watchCancel polls the cancel key and cancels the job (errCancelled) once the
// client has left (ADR-038).
func (w *Worker) watchCancel(ctx context.Context, cancel context.CancelCauseFunc, d *queue.Delivery) {
	t := time.NewTicker(w.o.CancelPollInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c, err := reply.Cancelled(ctx, w.o.Redis, w.o.Prefix, d.Job.ID)
			if err != nil {
				if ctx.Err() == nil {
					w.log.Warn("cancel check failed", "request_id", d.Job.ID, "error", err)
				}
				continue
			}
			if c {
				cancel(errCancelled)
				return
			}
		}
	}
}

// stopped is the result for a job whose context ended: cancelled by the client
// (counted under phase, finished with Done) or abandoned (shutdown / lost
// ownership: left pending).
func (w *Worker) stopped(ctx context.Context, phase string) (*reply.Reply, string) {
	if errors.Is(context.Cause(ctx), errCancelled) {
		w.m.cancelled.WithLabelValues(phase).Inc()
		return nil, outCancelled
	}
	return nil, outAbandoned
}

func failReply(d *queue.Delivery, status int, errType, msg, backendName string, attempts int) *reply.Reply {
	body, _ := json.Marshal(openai.ErrorBody{Error: openai.ErrorDetail{Message: msg, Type: errType}}) //nolint:errcheck // fixed shape
	return &reply.Reply{ID: d.Job.ID, Status: status, Body: body, Backend: backendName, Attempts: attempts}
}

// abortChunk is the error JSON an abort message carries (ADR-052).
func abortChunk(msg string) string {
	b, _ := json.Marshal(openai.ErrorBody{Error: openai.ErrorDetail{Message: msg, Type: "upstream_error", Code: "stream_interrupted"}}) //nolint:errcheck // fixed shape
	return string(b)
}

// handle runs §3.2 steps 4–5 and returns the reply to push (nil for none) and
// the outcome label. Stream messages are pushed here, chunk by chunk.
func (w *Worker) handle(ctx context.Context, d *queue.Delivery, h *held) (*reply.Reply, string) {
	job := d.Job
	if job.EnqueuedMS > 0 {
		w.m.queueWait.Observe(float64(w.now().UnixMilli()-job.EnqueuedMS) / 1000)
	}
	// The client may have left while the job waited in the queue.
	if c, err := reply.Cancelled(ctx, w.o.Redis, w.o.Prefix, job.ID); err != nil {
		w.log.Warn("cancel check failed", "request_id", job.ID, "error", err)
	} else if c {
		w.m.cancelled.WithLabelValues(phaseQueued).Inc()
		return nil, outCancelled
	}
	// A reclaimed stream that had already started cannot be resumed (ADR-041).
	if job.Stream && d.Deliveries > 1 {
		started, err := reply.StreamStarted(ctx, w.o.Redis, w.o.Prefix, job.ID)
		if err != nil {
			if ctx.Err() == nil {
				w.log.Warn("stream marker check failed", "request_id", job.ID, "error", err)
			}
			return nil, outAbandoned // leave it pending; the next delivery asks again
		}
		if started {
			ab := reply.Reply{ID: job.ID, Kind: reply.KindAbort, Seq: 1, Epoch: d.Deliveries,
				Chunk: abortChunk("the worker streaming this response died")}
			if err := w.pushStream(ctx, job.ReplyTo, ab); err != nil {
				w.log.Error("abort push failed", "request_id", job.ID, "error", err)
				return nil, outAbandoned
			}
			return nil, outStreamBroken
		}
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
			return w.stopped(ctx, phaseWaiting)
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
				return w.stopped(ctx, phaseWaiting)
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
		pick, ok, err := w.slots.Pick(ctx, avail)
		name, token := pick.Name, pick.Token
		if err != nil && ctx.Err() != nil {
			return w.stopped(ctx, phaseWaiting)
		}
		if err != nil {
			w.log.Warn("slot acquire failed", "request_id", job.ID, "error", err)
		}
		if !ok {
			w.m.capacityWaits.Inc()
			sleep(ctx, min(bo.next(), remaining))
			continue
		}
		by := "slots"
		if pick.Scored {
			by = "score"
		}
		w.m.picks.WithLabelValues(name, by).Inc()
		h.set(name, token)
		bo.reset()
		if prev != "" {
			w.m.fallbacks.WithLabelValues(prev, name).Inc()
		}
		timeout := min(w.o.AttemptTimeout, remaining)
		start := w.now()
		var (
			status int
			body   []byte
			cerr   error
		)
		if job.Stream {
			var sr streamResult
			sr, status, body, cerr = w.runStream(ctx, d, name, timeout, attempts+1)
			if sr.done {
				w.backendDur(name, start)
				h.set("", "")
				w.release(ctx, name, token)
				return nil, sr.outcome
			}
		} else {
			actx, acancel := context.WithTimeout(ctx, timeout)
			status, body, cerr = w.o.Client.Chat(actx, w.byName[name], job.Body)
			acancel()
		}
		w.backendDur(name, start)
		h.set("", "")
		w.release(ctx, name, token)
		attempts++
		tried[name] = true
		prev = name

		if ctx.Err() != nil {
			return w.stopped(ctx, phaseWaiting)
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

func (w *Worker) backendDur(name string, start time.Time) {
	w.m.backendDur.WithLabelValues(name).Observe(w.now().Sub(start).Seconds())
}

// streamResult says whether runStream carried a stream past its first chunk
// (done: the outcome is final, the breaker and all stream messages are
// handled) or the attempt failed before that and the caller classifies it.
type streamResult struct {
	done    bool
	outcome string
}

// pushStream pushes one stream message and counts it.
func (w *Worker) pushStream(ctx context.Context, pod string, r reply.Reply) error {
	w.m.pushes.Inc()
	return reply.PushChunk(ctx, w.o.Redis, w.o.Prefix, pod, r, w.o.ReplyTTL)
}

// runStream calls the backend with streaming and relays chunks. Until the first
// chunk it behaves like a Chat attempt (timeout = firstTimeout, failure is
// returned for the fallback loop). After it there is no fallback (ADR-046):
// the stream ends with end or abort, limited by STREAM_IDLE_TIMEOUT and
// STREAM_MAX_DURATION, not by the job deadline (ADR-042).
func (w *Worker) runStream(ctx context.Context, d *queue.Delivery, name string, firstTimeout time.Duration, attempt int) (sr streamResult, status int, body []byte, err error) {
	job := d.Job
	rctx, rcancel := context.WithCancelCause(ctx)
	defer rcancel(nil)
	first := time.AfterFunc(firstTimeout, func() { rcancel(errFirstTimeout) })
	defer first.Stop()
	maxT := time.AfterFunc(w.o.StreamMaxDuration, func() { rcancel(errMaxDuration) })
	defer maxT.Stop()
	start := w.now()

	st, status, body, cerr := w.o.Client.ChatStream(rctx, w.byName[name], job.Body)
	if cerr != nil || st == nil {
		return streamResult{}, status, body, w.preChunkErr(rctx, cerr)
	}
	defer st.Close() //nolint:errcheck // read-only body
	data, nerr := st.Next()
	if nerr != nil {
		if errors.Is(nerr, io.EOF) { // [DONE] with no chunk at all: not a usable answer
			nerr = backend.ErrStreamBroken
		}
		return streamResult{}, 0, nil, w.preChunkErr(rctx, nerr)
	}
	first.Stop()
	w.m.ttft.WithLabelValues(name).Observe(w.now().Sub(start).Seconds())
	idle := time.AfterFunc(w.o.StreamIdleTimeout, func() { rcancel(errIdle) })
	defer idle.Stop()

	// From here on the stream is ours: every exit below is final.
	var seq int64
	r := reply.Reply{ID: job.ID, Status: 200, Kind: reply.KindChunk, Epoch: d.Deliveries, Backend: name, Attempts: attempt}
	for {
		r.Seq, r.Chunk = seq, data
		if perr := w.pushStream(ctx, job.ReplyTo, r); perr != nil {
			if ctx.Err() == nil {
				w.log.Error("chunk push failed, stream stopped", "request_id", job.ID, "error", perr)
			}
			// Leave the job pending: a reclaim finds the marker and aborts (rule 3).
			return streamResult{done: true, outcome: w.stoppedOr(ctx, phaseStreaming, outAbandoned)}, 0, nil, nil
		}
		w.m.chunks.WithLabelValues(name).Inc()
		seq++
		r.Backend, r.Attempts = "", 0 // only Seq 0 carries them
		idle.Reset(w.o.StreamIdleTimeout)

		data, nerr = st.Next()
		switch {
		case nerr == nil:
			continue
		case errors.Is(nerr, io.EOF):
			end := reply.Reply{ID: job.ID, Status: 200, Kind: reply.KindEnd, Seq: seq, Epoch: d.Deliveries}
			fin, fc := w.bg(ctx)
			perr := w.pushStream(fin, job.ReplyTo, end)
			fc()
			if perr != nil {
				w.log.Error("end push failed", "request_id", job.ID, "error", perr)
				return streamResult{done: true, outcome: outAbandoned}, 0, nil, nil
			}
			w.m.backendReqs.WithLabelValues(name, backend.OK.String()).Inc()
			w.success(ctx, name)
			return streamResult{done: true, outcome: outOK}, 0, nil, nil
		}
		// The stream broke. Why decides what is told and who is blamed.
		if ctx.Err() != nil {
			_, out := w.stopped(ctx, phaseStreaming)
			return streamResult{done: true, outcome: out}, 0, nil, nil
		}
		outcome, msg, blame := outStreamBroken, "the backend ended the response early", true
		switch context.Cause(rctx) {
		case errIdle:
			outcome, msg, blame = outUpstream, "the backend stopped sending", false
		case errMaxDuration, errFirstTimeout:
			outcome, msg, blame = outUpstream, "the response took too long", false
		}
		ab := reply.Reply{ID: job.ID, Kind: reply.KindAbort, Seq: seq, Epoch: d.Deliveries, Chunk: abortChunk(msg)}
		fin, fc := w.bg(ctx)
		perr := w.pushStream(fin, job.ReplyTo, ab)
		fc()
		if blame {
			w.m.backendReqs.WithLabelValues(name, backend.Error.String()).Inc()
			w.fail(ctx, name)
		} else {
			w.m.backendReqs.WithLabelValues(name, backend.Timeout.String()).Inc()
		}
		if perr != nil {
			w.log.Error("abort push failed", "request_id", job.ID, "error", perr)
			return streamResult{done: true, outcome: outAbandoned}, 0, nil, nil
		}
		return streamResult{done: true, outcome: outcome}, 0, nil, nil
	}
}

// stoppedOr returns the cancelled outcome if the client left, else def.
func (w *Worker) stoppedOr(ctx context.Context, phase, def string) string {
	if ctx.Err() != nil {
		_, out := w.stopped(ctx, phase)
		return out
	}
	return def
}

// preChunkErr turns a failure before the first chunk into an error Classify
// understands: our own first-chunk (or max) timer becomes a deadline error.
func (w *Worker) preChunkErr(rctx context.Context, err error) error {
	switch context.Cause(rctx) {
	case errFirstTimeout, errMaxDuration:
		return fmt.Errorf("stream attempt: %w", context.DeadlineExceeded)
	}
	return err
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
