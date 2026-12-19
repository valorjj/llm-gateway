// Package gateway is the HTTP entry of the gateway process (architecture.md
// §2, §4, §10): it validates a request, queues it, and waits for the reply that
// the per-pod dispatcher routes back by job id.
package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"

	"github.com/valorjj/llm-gateway/internal/openai"
	"github.com/valorjj/llm-gateway/internal/queue"
	"github.com/valorjj/llm-gateway/internal/reply"
)

// Config is the gateway's runtime configuration (architecture.md §8).
type Config struct {
	PodName        string
	ModelName      string
	MaxQueue       int64
	RequestTimeout time.Duration
	MaxBodyBytes   int64
	// StreamIdleTimeout is the longest silence between two stream messages;
	// StreamMaxDuration bounds a whole stream (the gateway allows 5s more than
	// the worker). Zero means the defaults (10s, 35s).
	StreamIdleTimeout time.Duration
	StreamMaxDuration time.Duration

	// Redis and KeyPrefix are what SetCancel writes the cancel key with (not
	// environment settings; cmd/gateway fills them in).
	Redis     redis.Cmdable
	KeyPrefix string
}

const (
	defaultStreamIdle = 10 * time.Second
	defaultStreamMax  = 35 * time.Second
)

// statusClientClosed is only a metrics label: nginx's 499 for "client went away".
const statusClientClosed = 499

// Gateway serves the HTTP API.
type Gateway struct {
	cfg      Config
	q        *queue.Queue
	disp     *reply.Dispatcher
	gatherer prometheus.Gatherer
	log      *slog.Logger
	now      func() time.Time

	draining atomic.Bool

	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
	rejected prometheus.Counter
	inflight prometheus.Gauge
	deadline *prometheus.CounterVec

	sm          streamMetrics
	streamGrace time.Duration
}

// New builds a Gateway. reg registers the gateway metrics and is served on
// /metrics. The dispatcher must be created with the same Registry so the orphan
// counter is exposed too; run it with Serve (or Dispatcher.Run).
func New(cfg Config, q *queue.Queue, disp *reply.Dispatcher, reg *prometheus.Registry, log *slog.Logger) *Gateway {
	if cfg.StreamIdleTimeout <= 0 {
		cfg.StreamIdleTimeout = defaultStreamIdle
	}
	if cfg.StreamMaxDuration <= 0 {
		cfg.StreamMaxDuration = defaultStreamMax
	}
	g := &Gateway{
		cfg: cfg, q: q, disp: disp, gatherer: reg, log: log, now: time.Now, streamGrace: defaultStreamGrace,
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "llmgw_gateway_requests_total", Help: "Chat requests by HTTP status code (499 = client went away).",
		}, []string{"code"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "llmgw_gateway_request_duration_seconds", Help: "Chat request duration by HTTP status code.",
			Buckets: []float64{.05, .1, .25, .5, 1, 2.5, 3, 4, 5, 6, 8, 10, 20, 40, 60, 120},
		}, []string{"code"}),
		rejected: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "llmgw_gateway_queue_rejected_total", Help: "Requests rejected with 429 because the queue was full.",
		}),
		inflight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "llmgw_gateway_inflight", Help: "Chat requests currently waiting for a reply.",
		}),
		deadline: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "llmgw_gateway_client_deadline_total",
			Help: "Requests carrying X-Request-Timeout-Ms: applied=yes when it shortened the deadline, ignored otherwise (invalid, <= 0, or not shorter).",
		}, []string{"applied"}),
	}
	g.deadline.WithLabelValues("yes")
	g.deadline.WithLabelValues("ignored")
	statsErrs := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "llmgw_queue_stats_errors_total", Help: "Scrapes where the queue lag/pending could not be read.",
	})
	g.sm = newStreamMetrics(cfg)
	reg.MustRegister(g.requests, g.duration, g.rejected, g.inflight, g.deadline, statsErrs, newQueueCollector(q, statsErrs))
	g.sm.register(reg)
	return g
}

// Handler returns the API handler. It does not serve /metrics (ADR-079); see
// MetricsHandler.
func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", g.chat)
	mux.HandleFunc("GET /v1/models", g.models)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", g.readyz)
	return mux
}

// MetricsHandler returns the handler of the metrics-only listener.
func (g *Gateway) MetricsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(g.gatherer, promhttp.HandlerOpts{}))
	return mux
}

// clientDeadlineHeader carries the client's own patience in milliseconds (ADR-081).
const clientDeadlineHeader = "X-Request-Timeout-Ms"

// effectiveTimeout is min(REQUEST_TIMEOUT, header). A missing, non-integer or
// non-positive header is ignored. The metric counts only requests with a header.
func (g *Gateway) effectiveTimeout(r *http.Request) time.Duration {
	timeout := g.cfg.RequestTimeout
	v := r.Header.Get(clientDeadlineHeader)
	if v == "" {
		return timeout
	}
	ms, err := strconv.ParseInt(v, 10, 64)
	if err != nil || ms <= 0 || ms > int64(timeout/time.Millisecond) {
		g.deadline.WithLabelValues("ignored").Inc()
		return timeout
	}
	if d := time.Duration(ms) * time.Millisecond; d < timeout {
		g.deadline.WithLabelValues("yes").Inc()
		return d
	}
	g.deadline.WithLabelValues("ignored").Inc()
	return timeout
}

// BeginDrain makes /readyz answer 503. New requests are still served.
func (g *Gateway) BeginDrain() { g.draining.Store(true) }

// readyz deliberately ignores Redis health (architecture.md §10).
func (g *Gateway) readyz(w http.ResponseWriter, _ *http.Request) {
	if g.draining.Load() || !g.disp.Ready() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (g *Gateway) models(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	// The client may be gone; nothing useful to do with a write error.
	_ = json.NewEncoder(w).Encode(map[string]any{
		"object": "list",
		"data":   []map[string]any{{"id": g.cfg.ModelName, "object": "model", "created": 0, "owned_by": "llm-gateway"}},
	})
}

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (s *statusWriter) WriteHeader(c int) {
	if s.code == 0 {
		s.code = c
	}
	s.ResponseWriter.WriteHeader(c)
}

// Unwrap lets http.NewResponseController reach Flush and SetWriteDeadline.
func (s *statusWriter) Unwrap() http.ResponseWriter { return s.ResponseWriter }

func (s *statusWriter) Write(b []byte) (int, error) {
	if s.code == 0 {
		s.code = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

func newJobID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("job id: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// clientRequestID returns the client's X-Request-Id if it is short printable
// ASCII (it is only echoed and logged), else "".
func clientRequestID(r *http.Request) string {
	v := r.Header.Get("X-Request-Id")
	if v == "" || len(v) > 128 {
		return ""
	}
	for _, c := range []byte(v) {
		if c < 0x21 || c > 0x7e {
			return ""
		}
	}
	return v
}

func (g *Gateway) chat(w http.ResponseWriter, r *http.Request) {
	start := g.now()
	sw := &statusWriter{ResponseWriter: w}
	g.inflight.Inc()
	defer func() {
		g.inflight.Dec()
		code := sw.code
		if code == 0 {
			code = statusClientClosed
		}
		label := strconv.Itoa(code)
		g.requests.WithLabelValues(label).Inc()
		g.duration.WithLabelValues(label).Observe(g.now().Sub(start).Seconds())
	}()
	g.serveChat(sw, r, start)
}

func (g *Gateway) serveChat(w *statusWriter, r *http.Request, start time.Time) {
	jobID, err := newJobID()
	if err != nil {
		openai.WriteError(w, http.StatusServiceUnavailable, "service_unavailable", "cannot create request id")
		return
	}
	reqID := clientRequestID(r)
	if reqID == "" {
		reqID = jobID
	}
	w.Header().Set("X-Request-Id", reqID)
	log := g.log.With("request_id", reqID, "job_id", jobID)

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, g.cfg.MaxBodyBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			openai.WriteError(w, http.StatusRequestEntityTooLarge, "invalid_request_error",
				fmt.Sprintf("request body exceeds %d bytes", g.cfg.MaxBodyBytes))
			return
		}
		openai.WriteError(w, http.StatusBadRequest, "invalid_request_error", "cannot read request body")
		return
	}
	var req openai.ChatRequest
	if err := json.Unmarshal(body, &req); err != nil {
		openai.WriteError(w, http.StatusBadRequest, "invalid_request_error", "invalid JSON: "+err.Error())
		return
	}
	if err := openai.Validate(&req, g.cfg.ModelName); err != nil {
		if errors.Is(err, openai.ErrModelNotFound) {
			openai.WriteError(w, http.StatusNotFound, "model_not_found", err.Error())
		} else {
			openai.WriteError(w, http.StatusBadRequest, "invalid_request_error", err.Error())
		}
		return
	}
	timeout := g.effectiveTimeout(r)
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()
	deadline := start.Add(timeout)

	lag, err := g.q.Lag(ctx)
	if err != nil {
		g.redisFailed(w, r, log, err)
		return
	}
	if lag >= g.cfg.MaxQueue {
		g.rejected.Inc()
		w.Header().Set("Retry-After", "1")
		openai.WriteError(w, http.StatusTooManyRequests, "queue_full", "the queue is full, retry shortly")
		return
	}

	// Register before XADD so a fast reply cannot arrive before its waiter exists.
	var ch <-chan reply.Reply
	var unregister func()
	if req.Stream {
		ch, unregister = g.disp.RegisterStream(jobID, streamBuffer)
	} else {
		ch, unregister = g.disp.Register(jobID)
	}
	defer unregister()
	err = g.q.Enqueue(ctx, queue.Job{
		Version: queue.JobVersion, Stream: req.Stream,
		ID: jobID, ReplyTo: g.cfg.PodName, DeadlineMS: deadline.UnixMilli(), EnqueuedMS: g.now().UnixMilli(), Body: body,
	})
	if err != nil {
		g.redisFailed(w, r, log, err)
		return
	}
	// From here a worker may be running the job. Unless a terminal message
	// (complete response, end, abort) reaches us, tell workers nobody waits.
	finished := false
	defer func() {
		if !finished {
			g.sendCancel(jobID, log)
		}
	}()

	select {
	case rep, ok := <-ch:
		switch {
		case !ok:
			// Closed without a message: cannot happen for the first message
			// (buffer 256), handled for completeness.
			g.sm.streams.WithLabelValues("overflow").Inc()
			openai.WriteError(w, http.StatusBadGateway, "upstream_error", "stream interrupted")
		case rep.Kind == reply.KindFull:
			finished = true
			if req.Stream {
				g.writeFullForStream(w, rep)
			} else {
				g.writeReply(w, rep)
			}
		default:
			finished = g.relayStream(w, r, log, ch, rep, start)
		}
	case <-ctx.Done():
		if r.Context().Err() != nil {
			log.Info("client went away")
			if req.Stream {
				g.sm.streams.WithLabelValues("client_cancel").Inc()
			}
			return
		}
		if req.Stream {
			g.sm.streams.WithLabelValues("timeout").Inc()
		}
		openai.WriteError(w, http.StatusGatewayTimeout, "timeout", "request deadline exceeded")
	}
}

// sendCancel leaves the cancel key for workers. It must outlive the request
// context (the client is usually gone), so it detaches and bounds itself.
func (g *Gateway) sendCancel(jobID string, log *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(context.Background()), time.Second)
	defer cancel()
	ttl := g.cfg.RequestTimeout + g.cfg.StreamMaxDuration
	if err := reply.SetCancel(ctx, g.cfg.Redis, g.cfg.KeyPrefix, jobID, ttl); err != nil {
		log.Warn("cannot set cancel key", "err", err)
		return
	}
	g.sm.cancels.Inc()
}

func (g *Gateway) redisFailed(w *statusWriter, r *http.Request, log *slog.Logger, err error) {
	if r.Context().Err() != nil {
		log.Info("client went away")
		return
	}
	log.Error("redis command failed", "err", err)
	openai.WriteError(w, http.StatusServiceUnavailable, "service_unavailable", "queue is unavailable")
}

func (g *Gateway) writeReply(w *statusWriter, rep reply.Reply) {
	if rep.Backend != "" {
		w.Header().Set("X-LLMGW-Backend", rep.Backend)
	}
	if rep.Attempts > 0 {
		w.Header().Set("X-LLMGW-Attempts", strconv.Itoa(rep.Attempts))
	}
	body := rep.Body
	switch {
	case rep.Status == http.StatusOK:
		body = g.rewriteModel(body)
	case len(body) == 0:
		typ := "upstream_unavailable"
		if rep.Status < 500 {
			typ = "invalid_request_error"
		}
		openai.WriteError(w, rep.Status, typ, "backend returned an empty error")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(rep.Status)
	// The client may be gone; nothing useful to do with a write error.
	_, _ = w.Write(body)
}

// rewriteModel sets "model" to the public name, keeping every other field. A
// body that is not a JSON object is returned unchanged.
func (g *Gateway) rewriteModel(body []byte) []byte {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil || m == nil {
		return body
	}
	name, err := json.Marshal(g.cfg.ModelName)
	if err != nil {
		return body
	}
	m["model"] = name
	out, err := json.Marshal(m)
	if err != nil {
		return body
	}
	return out
}

// Serve runs the API server on ln, the metrics server on mln and the reply
// dispatcher until ctx is cancelled, then shuts down in the order of
// architecture.md §10: readiness down → keep serving for delay → API
// http.Server.Shutdown (waits for in-flight requests up to shutdownTimeout) →
// metrics server → stop the dispatcher. /metrics therefore stays scrapable
// while the API drains.
func (g *Gateway) Serve(ctx context.Context, ln, mln net.Listener, delay, shutdownTimeout time.Duration) error {
	srv := &http.Server{Handler: g.Handler(), ReadHeaderTimeout: 5 * time.Second}
	msrv := &http.Server{Handler: g.MetricsHandler(), ReadHeaderTimeout: 5 * time.Second}

	dctx, stopDisp := context.WithCancel(context.Background())
	dispDone := make(chan struct{})
	go func() {
		defer close(dispDone)
		_ = g.disp.Run(dctx) // Run returns nil on cancel
	}()
	defer func() { stopDisp(); <-dispDone }()

	errc := make(chan error, 2)
	go func() { errc <- srv.Serve(ln) }()
	go func() { errc <- msrv.Serve(mln) }()
	// Whichever server is still up when we return must be closed.
	defer msrv.Close() //nolint:errcheck // best effort on the error path; graceful path already shut it down
	defer srv.Close()  //nolint:errcheck // same

	select {
	case err := <-errc:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
	}
	g.log.Info("draining", "delay", delay.String())
	g.BeginDrain()
	select {
	case err := <-errc:
		return fmt.Errorf("serve: %w", err)
	case <-time.After(delay):
	}
	sctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	mctx, mcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer mcancel()
	if err := msrv.Shutdown(mctx); err != nil {
		return fmt.Errorf("shutdown metrics: %w", err)
	}
	return nil
}
