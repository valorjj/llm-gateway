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
}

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
}

// New builds a Gateway. reg registers the gateway metrics and is served on
// /metrics. The dispatcher must be created with the same Registry so the orphan
// counter is exposed too; run it with Serve (or Dispatcher.Run).
func New(cfg Config, q *queue.Queue, disp *reply.Dispatcher, reg *prometheus.Registry, log *slog.Logger) *Gateway {
	g := &Gateway{
		cfg: cfg, q: q, disp: disp, gatherer: reg, log: log, now: time.Now,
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
	}
	statsErrs := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "llmgw_queue_stats_errors_total", Help: "Scrapes where the queue lag/pending could not be read.",
	})
	reg.MustRegister(g.requests, g.duration, g.rejected, g.inflight, statsErrs, newQueueCollector(q, statsErrs))
	return g
}

// Handler returns the HTTP handler.
func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", g.chat)
	mux.HandleFunc("GET /v1/models", g.models)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", g.readyz)
	mux.Handle("GET /metrics", promhttp.HandlerFor(g.gatherer, promhttp.HandlerOpts{}))
	return mux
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
	// TODO(T19): remove once the gateway streams (plan.md T19). openai.Validate
	// accepts stream=true since T17; until then the gateway keeps rejecting it.
	if req.Stream {
		openai.WriteError(w, http.StatusBadRequest, "invalid_request_error", "stream=true is not supported yet")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), g.cfg.RequestTimeout)
	defer cancel()
	deadline := start.Add(g.cfg.RequestTimeout)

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
	ch, unregister := g.disp.Register(jobID)
	defer unregister()
	err = g.q.Enqueue(ctx, queue.Job{
		ID: jobID, ReplyTo: g.cfg.PodName, DeadlineMS: deadline.UnixMilli(), EnqueuedMS: g.now().UnixMilli(), Body: body,
	})
	if err != nil {
		g.redisFailed(w, r, log, err)
		return
	}

	select {
	case rep := <-ch:
		g.writeReply(w, rep)
	case <-ctx.Done():
		if r.Context().Err() != nil {
			log.Info("client went away")
			return
		}
		openai.WriteError(w, http.StatusGatewayTimeout, "timeout", "request deadline exceeded")
	}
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

// Serve runs the HTTP server on ln and the reply dispatcher until ctx is
// cancelled, then shuts down in the order of architecture.md §10: readiness
// down → keep serving for delay → http.Server.Shutdown (waits for in-flight
// requests up to shutdownTimeout) → stop the dispatcher.
func (g *Gateway) Serve(ctx context.Context, ln net.Listener, delay, shutdownTimeout time.Duration) error {
	srv := &http.Server{Handler: g.Handler(), ReadHeaderTimeout: 5 * time.Second}

	dctx, stopDisp := context.WithCancel(context.Background())
	dispDone := make(chan struct{})
	go func() {
		defer close(dispDone)
		_ = g.disp.Run(dctx) // Run returns nil on cancel
	}()
	defer func() { stopDisp(); <-dispDone }()

	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()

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
	return nil
}
