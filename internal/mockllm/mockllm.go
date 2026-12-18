// Package mockllm is a deterministic stand-in for a vLLM OpenAI-compatible
// server. Latency, a concurrency limit (429) and a failure rate (500) are
// configurable, and /admin/fault changes latency, failure rate and stream
// faults (cut / stall after N chunks) at runtime. stream=true answers as SSE.
package mockllm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/valorjj/llm-gateway/internal/openai"
)

const maxBodyBytes = 1 << 20

// codeCanceled labels requests whose client went away before a response.
const codeCanceled = "499"

// Config holds the MOCK_* settings.
type Config struct {
	Model          string
	LatencyMS      int
	JitterMS       int
	PerTokenMS     int
	MaxConcurrency int
	FailRate       float64
	Seed           int64

	// QueueMax is how many requests may wait for a free concurrency slot.
	// 0 (default) keeps the original behaviour: over the limit -> 429 at once.
	QueueMax int
	// KVCapacityTokens is the denominator of vllm:kv_cache_usage_perc.
	// 0 means defaultKVCapacityTokens.
	KVCapacityTokens int
}

const (
	maxQueueMax             = 256
	defaultKVCapacityTokens = 4096
)

// Validate reports out-of-range values.
func (c Config) Validate() error {
	var errs []error
	if c.Model == "" {
		errs = append(errs, errors.New("MOCK_MODEL: must not be empty"))
	}
	if c.LatencyMS < 0 {
		errs = append(errs, errors.New("MOCK_LATENCY_MS: must be >= 0"))
	}
	if c.JitterMS < 0 {
		errs = append(errs, errors.New("MOCK_LATENCY_JITTER_MS: must be >= 0"))
	}
	if c.PerTokenMS < 0 {
		errs = append(errs, errors.New("MOCK_PER_TOKEN_MS: must be >= 0"))
	}
	if c.MaxConcurrency < 1 {
		errs = append(errs, errors.New("MOCK_MAX_CONCURRENCY: must be >= 1"))
	}
	if c.FailRate < 0 || c.FailRate > 1 {
		errs = append(errs, errors.New("MOCK_FAIL_RATE: must be within [0, 1]"))
	}
	if c.QueueMax < 0 || c.QueueMax > maxQueueMax {
		errs = append(errs, fmt.Errorf("MOCK_QUEUE_MAX: must be within [0, %d]", maxQueueMax))
	}
	if c.KVCapacityTokens < 0 {
		errs = append(errs, errors.New("MOCK_KV_CAPACITY_TOKENS: must be >= 1"))
	}
	return errors.Join(errs...)
}

// WaitFunc waits for d or until ctx ends (returning ctx's error).
type WaitFunc func(ctx context.Context, d time.Duration) error

func timerWait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Server is the mock backend. Create it with New.
type Server struct {
	model      string
	jitterMS   int
	perTokenMS int
	maxConc    int64
	wait       WaitFunc

	mu        sync.Mutex // guards rng, latencyMS, failRate
	rng       *rand.Rand
	latencyMS int
	failRate  float64

	streamBreakAfter int // guarded by mu; 0 = off
	streamStallAfter int // guarded by mu; 0 = off

	inflight atomic.Int64 // requests being served (queue mode: guarded by qmu)
	seq      atomic.Int64

	// Queue mode (queueMax > 0): requests over maxConc wait here in arrival order.
	queueMax int
	qmu      sync.Mutex
	waiters  []chan struct{} // guarded by qmu; a closed channel means "slot handed over"
	waiting  atomic.Int64

	kvCapacity int64
	kvTokens   atomic.Int64 // prompt + output tokens of requests being served

	requests *prometheus.CounterVec
	gauge    prometheus.Gauge
	handler  http.Handler
}

// Option customizes a Server (used by tests).
type Option func(*Server)

// WithWait replaces the delay function.
func WithWait(w WaitFunc) Option { return func(s *Server) { s.wait = w } }

// New builds a Server and registers its metrics on reg.
func New(cfg Config, reg prometheus.Registerer, opts ...Option) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	s := &Server{
		model:      cfg.Model,
		jitterMS:   cfg.JitterMS,
		perTokenMS: cfg.PerTokenMS,
		maxConc:    int64(cfg.MaxConcurrency),
		queueMax:   cfg.QueueMax,
		kvCapacity: int64(cfg.KVCapacityTokens),
		wait:       timerWait,
		rng:        rand.New(rand.NewSource(cfg.Seed)),
		latencyMS:  cfg.LatencyMS,
		failRate:   cfg.FailRate,
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "llmgw_mock_requests_total", Help: "Mock chat requests by HTTP status code.",
		}, []string{"code"}),
		gauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "llmgw_mock_inflight", Help: "Chat requests currently being served.",
		}),
	}
	if s.kvCapacity == 0 {
		s.kvCapacity = defaultKVCapacityTokens
	}
	for _, o := range opts {
		o(s)
	}
	// The three vllm: gauges intentionally break the llmgw_ naming rule: they
	// reuse the real vLLM names so the collector reads mock and real servers alike.
	vllmGauges := []prometheus.Collector{
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "vllm:num_requests_running", Help: "Requests being served."},
			func() float64 { return float64(s.inflight.Load()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "vllm:num_requests_waiting", Help: "Requests waiting in the mock queue."},
			func() float64 { return float64(s.waiting.Load()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "vllm:kv_cache_usage_perc", Help: "Simulated KV cache usage in [0, 1]."},
			func() float64 {
				return math.Min(1, float64(s.kvTokens.Load())/float64(s.kvCapacity))
			}),
	}
	for _, c := range append([]prometheus.Collector{s.requests, s.gauge}, vllmGauges...) {
		if err := reg.Register(c); err != nil {
			return nil, fmt.Errorf("register metrics: %w", err)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", s.chat)
	mux.HandleFunc("GET /v1/models", s.models)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("PUT /admin/fault", s.fault)
	if g, ok := reg.(prometheus.Gatherer); ok {
		mux.Handle("GET /metrics", promhttp.HandlerFor(g, promhttp.HandlerOpts{}))
	}
	s.handler = mux
	return s, nil
}

// Handler returns the HTTP handler. /metrics is served only when the
// Registerer given to New is also a Gatherer (e.g. *prometheus.Registry).
func (s *Server) Handler() http.Handler { return s.handler }

// Delay computes the simulated latency for a response of outTokens tokens:
// base + uniform jitter in [0, jitter] + per-token * outTokens.
func (s *Server) Delay(outTokens int) time.Duration {
	s.mu.Lock()
	ms := s.latencyMS
	if s.jitterMS > 0 {
		ms += s.rng.Intn(s.jitterMS + 1)
	}
	s.mu.Unlock()
	ms += s.perTokenMS * outTokens
	return time.Duration(ms) * time.Millisecond
}

func (s *Server) shouldFail() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rng.Float64() < s.failRate
}

func (s *Server) count(code int) { s.requests.WithLabelValues(strconv.Itoa(code)).Inc() }

func (s *Server) models(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"object": "list",
		"data":   []map[string]any{{"id": s.model, "object": "model", "owned_by": "mockllm"}},
	})
}

func (s *Server) fail(w http.ResponseWriter, status int, typ, msg string) {
	s.count(status)
	openai.WriteError(w, status, typ, msg)
}

func (s *Server) chat(w http.ResponseWriter, r *http.Request) {
	var req openai.ChatRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err := dec.Decode(&req); err != nil {
		s.fail(w, http.StatusBadRequest, "invalid_request_error", "invalid JSON: "+err.Error())
		return
	}
	if err := openai.Validate(&req, s.model); err != nil {
		if errors.Is(err, openai.ErrModelNotFound) {
			s.fail(w, http.StatusNotFound, "not_found_error", err.Error())
		} else {
			s.fail(w, http.StatusBadRequest, "invalid_request_error", err.Error())
		}
		return
	}

	if s.queueMax == 0 {
		if s.inflight.Add(1) > s.maxConc {
			s.inflight.Add(-1)
			s.fail(w, http.StatusTooManyRequests, "rate_limit_error", "mock concurrency limit reached")
			return
		}
		defer s.inflight.Add(-1)
	} else {
		switch s.admit(r.Context()) {
		case admitFull:
			s.fail(w, http.StatusTooManyRequests, "rate_limit_error", "mock concurrency limit reached")
			return
		case admitCanceled:
			s.requests.WithLabelValues(codeCanceled).Inc() // left the queue before being served
			return
		}
		defer s.release()
	}
	s.gauge.Inc()
	defer s.gauge.Dec()

	if s.shouldFail() {
		s.fail(w, http.StatusInternalServerError, "server_error", "injected failure")
		return
	}

	content, finish, promptTokens, completionTokens := reply(&req)
	kv := &kvUse{s: s}
	kv.add(promptTokens)
	defer kv.done()
	if req.Stream {
		s.stream(w, r, &req, content, finish, promptTokens, completionTokens, kv)
		return
	}
	// Same total delay as one Delay(completionTokens) wait, but the output
	// tokens are counted into the KV gauge as the delay progresses.
	if err := s.wait(r.Context(), s.Delay(0)); err != nil {
		s.requests.WithLabelValues(codeCanceled).Inc() // client went away or ctx ended; nothing to write
		return
	}
	if s.perTokenMS == 0 {
		kv.add(completionTokens)
	}
	for i := 0; s.perTokenMS > 0 && i < completionTokens; i++ {
		if err := s.wait(r.Context(), time.Duration(s.perTokenMS)*time.Millisecond); err != nil {
			s.requests.WithLabelValues(codeCanceled).Inc()
			return
		}
		kv.add(1)
	}

	resp := openai.ChatResponse{
		ID:      fmt.Sprintf("chatcmpl-mock-%d", s.seq.Add(1)),
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   s.model,
		Choices: []openai.Choice{{
			Index:        0,
			Message:      openai.Message{Role: "assistant", Content: content},
			FinishReason: finish,
		}},
		Usage: openai.Usage{
			PromptTokens:     promptTokens,
			CompletionTokens: completionTokens,
			TotalTokens:      promptTokens + completionTokens,
		},
	}
	s.count(http.StatusOK)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

type admitResult int

const (
	admitOK admitResult = iota
	admitFull
	admitCanceled
)

// admit takes a concurrency slot in queue mode: at once when one is free,
// otherwise after waiting in FIFO order if the queue has room.
func (s *Server) admit(ctx context.Context) admitResult {
	s.qmu.Lock()
	if s.inflight.Load() < s.maxConc && len(s.waiters) == 0 {
		s.inflight.Add(1)
		s.qmu.Unlock()
		return admitOK
	}
	if len(s.waiters) >= s.queueMax {
		s.qmu.Unlock()
		return admitFull
	}
	ch := make(chan struct{})
	s.waiters = append(s.waiters, ch)
	s.waiting.Add(1)
	s.qmu.Unlock()

	select {
	case <-ch:
		return admitOK // release handed its slot over (inflight unchanged)
	case <-ctx.Done():
	}
	s.qmu.Lock()
	defer s.qmu.Unlock()
	for i, w := range s.waiters {
		if w == ch {
			s.waiters = append(s.waiters[:i], s.waiters[i+1:]...)
			s.waiting.Add(-1)
			return admitCanceled
		}
	}
	// The slot was handed over just as ctx ended: give it to the next waiter.
	s.releaseLocked()
	return admitCanceled
}

// release frees a slot in queue mode.
func (s *Server) release() {
	s.qmu.Lock()
	defer s.qmu.Unlock()
	s.releaseLocked()
}

func (s *Server) releaseLocked() {
	if len(s.waiters) > 0 {
		next := s.waiters[0]
		s.waiters = s.waiters[1:]
		s.waiting.Add(-1)
		close(next) // hand the slot over: inflight stays as it is
		return
	}
	s.inflight.Add(-1)
}

// kvUse tracks one request's share of the simulated KV cache: prompt tokens at
// the start, then output tokens as they are produced. done returns all of it.
type kvUse struct {
	s *Server
	n int64
}

func (k *kvUse) add(tokens int) {
	k.n += int64(tokens)
	k.s.kvTokens.Add(int64(tokens))
}

func (k *kvUse) done() { k.s.kvTokens.Add(-k.n) }

// codeBroken labels streams cut by the stream_break_after fault.
const codeBroken = "broken"

func wantsUsage(req *openai.ChatRequest) bool {
	var so struct {
		IncludeUsage bool `json:"include_usage"`
	}
	raw, ok := req.Extra["stream_options"]
	return ok && json.Unmarshal(raw, &so) == nil && so.IncludeUsage
}

// stream answers like vLLM's OpenAI server with stream=true: a role chunk
// after the base latency (this is the TTFT), one content chunk per token at
// PerTokenMS intervals, a finish chunk, an optional usage chunk and [DONE].
// Faults: stream_break_after / stream_stall_after count chunks sent, role
// chunk included. The concurrency slot is held until the stream ends.
func (s *Server) stream(w http.ResponseWriter, r *http.Request, req *openai.ChatRequest, content, finish string, promptTokens, completionTokens int, kv *kvUse) {
	ctx := r.Context()
	if err := s.wait(ctx, s.Delay(0)); err != nil {
		s.requests.WithLabelValues(codeCanceled).Inc()
		return
	}
	s.mu.Lock()
	breakAfter, stallAfter := s.streamBreakAfter, s.streamStallAfter
	s.mu.Unlock()

	rc := http.NewResponseController(w)
	id := fmt.Sprintf("chatcmpl-mock-%d", s.seq.Add(1))
	created := time.Now().Unix()
	sent := 0
	started := false
	// emit writes one event; it returns false when the client is gone.
	emit := func(chunk *openai.ChatChunk) bool {
		b, err := json.Marshal(chunk)
		if err != nil {
			return false // cannot happen for these types; treated as a dead stream
		}
		if !started {
			started = true
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			w.WriteHeader(http.StatusOK)
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
			return false
		}
		return rc.Flush() == nil
	}
	chunk := func(d openai.ChunkDelta, fin *string) *openai.ChatChunk {
		return &openai.ChatChunk{ID: id, Object: "chat.completion.chunk", Created: created, Model: s.model,
			Choices: []openai.ChunkChoice{{Index: 0, Delta: d, FinishReason: fin}}}
	}
	// after runs the fault hooks following a sent chunk; false ends the handler.
	after := func() bool {
		sent++
		if breakAfter > 0 && sent == breakAfter {
			s.requests.WithLabelValues(codeBroken).Inc()
			panic(http.ErrAbortHandler) // makes net/http drop the connection without a terminating chunk
		}
		if stallAfter > 0 && sent == stallAfter {
			<-ctx.Done() // hang until the client gives up
			s.requests.WithLabelValues(codeCanceled).Inc()
			return false
		}
		return true
	}
	canceled := func() { s.requests.WithLabelValues(codeCanceled).Inc() }

	if !emit(chunk(openai.ChunkDelta{Role: "assistant"}, nil)) {
		canceled()
		return
	}
	if !after() {
		return
	}
	for i, word := range strings.Fields(content) {
		if err := s.wait(ctx, time.Duration(s.perTokenMS)*time.Millisecond); err != nil {
			canceled()
			return
		}
		if i > 0 {
			word = " " + word
		}
		if !emit(chunk(openai.ChunkDelta{Content: word}, nil)) {
			canceled()
			return
		}
		kv.add(1)
		if !after() {
			return
		}
	}
	if !emit(chunk(openai.ChunkDelta{}, &finish)) {
		canceled()
		return
	}
	if !after() {
		return
	}
	if wantsUsage(req) {
		u := &openai.ChatChunk{ID: id, Object: "chat.completion.chunk", Created: created, Model: s.model,
			Choices: []openai.ChunkChoice{}, Usage: &openai.Usage{
				PromptTokens: promptTokens, CompletionTokens: completionTokens, TotalTokens: promptTokens + completionTokens}}
		if !emit(u) {
			canceled()
			return
		}
		if !after() {
			return
		}
	}
	if _, err := fmt.Fprint(w, "data: [DONE]\n\n"); err != nil || rc.Flush() != nil {
		canceled()
		return
	}
	s.count(http.StatusOK)
}

// reply builds the deterministic answer from the last user message and the
// token counts (whitespace-separated words as an approximation).
func reply(req *openai.ChatRequest) (content, finish string, promptTokens, completionTokens int) {
	last := ""
	for _, m := range req.Messages {
		promptTokens += len(strings.Fields(m.Content))
		if m.Role == "user" {
			last = m.Content
		}
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(last))
	words := strings.Fields(fmt.Sprintf("Mock reply %08x to: %s", h.Sum32(), last))
	finish = "stop"
	if req.MaxTokens != nil && len(words) > *req.MaxTokens {
		words = words[:*req.MaxTokens]
		finish = "length"
	}
	return strings.Join(words, " "), finish, promptTokens, len(words)
}

type faultRequest struct {
	FailRate  *float64 `json:"fail_rate"`
	LatencyMS *int     `json:"latency_ms"`

	// StreamBreakAfter drops the connection after the N-th chunk of a stream;
	// StreamStallAfter stops sending after the N-th chunk until the client
	// disconnects. 0 turns the fault off. Both apply to streams only.
	StreamBreakAfter *int `json:"stream_break_after"`
	StreamStallAfter *int `json:"stream_stall_after"`
}

func (s *Server) fault(w http.ResponseWriter, r *http.Request) {
	var f faultRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		openai.WriteError(w, http.StatusBadRequest, "invalid_request_error", "invalid fault JSON: "+err.Error())
		return
	}
	if f.FailRate != nil && (*f.FailRate < 0 || *f.FailRate > 1) {
		openai.WriteError(w, http.StatusBadRequest, "invalid_request_error", "fail_rate must be within [0, 1]")
		return
	}
	if f.LatencyMS != nil && *f.LatencyMS < 0 {
		openai.WriteError(w, http.StatusBadRequest, "invalid_request_error", "latency_ms must be >= 0")
		return
	}
	if (f.StreamBreakAfter != nil && *f.StreamBreakAfter < 0) || (f.StreamStallAfter != nil && *f.StreamStallAfter < 0) {
		openai.WriteError(w, http.StatusBadRequest, "invalid_request_error", "stream_break_after and stream_stall_after must be >= 0")
		return
	}
	s.mu.Lock()
	if f.StreamBreakAfter != nil {
		s.streamBreakAfter = *f.StreamBreakAfter
	}
	if f.StreamStallAfter != nil {
		s.streamStallAfter = *f.StreamStallAfter
	}
	if f.FailRate != nil {
		s.failRate = *f.FailRate
	}
	if f.LatencyMS != nil {
		s.latencyMS = *f.LatencyMS
	}
	fr, lat, sb, ss := s.failRate, s.latencyMS, s.streamBreakAfter, s.streamStallAfter
	s.mu.Unlock()
	cur := faultRequest{FailRate: &fr, LatencyMS: &lat, StreamBreakAfter: &sb, StreamStallAfter: &ss}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(cur)
}
