package gateway

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/valorjj/llm-gateway/internal/openai"
	"github.com/valorjj/llm-gateway/internal/reply"
)

const (
	streamBuffer       = 256              // yagni: fixed; a client slower than this many chunks is cut (overflow)
	streamWriteTimout  = 10 * time.Second // per-chunk write deadline
	defaultStreamGrace = 5 * time.Second  // gateway allows this much more than the worker's STREAM_MAX_DURATION
)

// streamMetrics are the SSE metrics (plan.md T19, ADR-047).
type streamMetrics struct {
	ttft       prometheus.Histogram
	interChunk prometheus.Histogram
	duration   prometheus.Histogram
	streams    *prometheus.CounterVec
	chunks     prometheus.Counter
	cancels    prometheus.Counter
}

func newStreamMetrics(cfg Config) streamMetrics {
	return streamMetrics{
		ttft: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "llmgw_gateway_stream_ttft_seconds", Help: "Request received to first chunk flushed.",
			Buckets: []float64{.05, .1, .25, .5, 1, 2.5, 5, 10, 20, 30, 60},
		}),
		interChunk: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "llmgw_gateway_stream_inter_chunk_seconds", Help: "Time between two chunks flushed to a client.",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
		}),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "llmgw_gateway_stream_duration_seconds", Help: "Request received to stream finished.",
			Buckets: []float64{.1, .5, 1, 2.5, 5, 10, 20, 30, 40, 60, 90, 120},
		}),
		streams: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "llmgw_gateway_streams_total",
			Help: "Stream requests by result: done, upstream_error, client_cancel, timeout, idle_timeout, overflow.",
		}, []string{"result"}),
		chunks: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "llmgw_gateway_stream_chunks_total", Help: "Chunks flushed to clients.",
		}),
		cancels: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "llmgw_gateway_cancels_sent_total", Help: "Cancel keys written because no terminal message was received.",
		}),
	}
}

func (m *streamMetrics) register(reg prometheus.Registerer) {
	reg.MustRegister(m.ttft, m.interChunk, m.duration, m.streams, m.chunks, m.cancels)
}

func errorLine(code, msg string) string {
	b, _ := json.Marshal(openai.ErrorBody{Error: openai.ErrorDetail{Message: msg, Type: "upstream_error", Code: code}}) // plain strings: cannot fail
	return "data: " + string(b) + "\n\n"
}

// writeFullForStream answers a stream request whose first message is a complete
// response. A non-200 is a normal status + JSON error. A 200 (an old worker
// that handled the stream job, ADR-049's one-time mix) is written as is under
// text/event-stream.
func (g *Gateway) writeFullForStream(w *statusWriter, rep reply.Reply) {
	if rep.Status != http.StatusOK {
		g.sm.streams.WithLabelValues("upstream_error").Inc()
		g.writeReply(w, rep)
		return
	}
	g.sm.streams.WithLabelValues("done").Inc()
	if rep.Backend != "" {
		w.Header().Set("X-LLMGW-Backend", rep.Backend)
	}
	if rep.Attempts > 0 {
		w.Header().Set("X-LLMGW-Attempts", strconv.Itoa(rep.Attempts))
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(rep.Body) // the client may be gone; nothing to do with the error
}

// relayStream writes the stream to the client, starting with first (not a
// complete response). It reports whether the stream ended with a terminal
// message (end or abort), i.e. whether workers need no cancel key.
func (g *Gateway) relayStream(w *statusWriter, r *http.Request, log *slog.Logger, ch <-chan reply.Reply, first reply.Reply, start time.Time) (terminal bool) {
	rc := http.NewResponseController(w)
	var st reply.StreamState
	result := ""
	defer func() {
		g.sm.streams.WithLabelValues(result).Inc()
		g.sm.duration.Observe(g.now().Sub(start).Seconds())
	}()

	wroteHeader := false
	write := func(rep reply.Reply, s string) error {
		if !wroteHeader {
			wroteHeader = true
			h := w.Header()
			h.Set("Content-Type", "text/event-stream")
			h.Set("Cache-Control", "no-cache")
			if rep.Backend != "" {
				h.Set("X-LLMGW-Backend", rep.Backend)
			}
			if rep.Attempts > 0 {
				h.Set("X-LLMGW-Attempts", strconv.Itoa(rep.Attempts))
			}
			w.WriteHeader(http.StatusOK)
		}
		// SetWriteDeadline fails only on writers that cannot do it; then the
		// request context still ends a stuck write when the client goes away.
		_ = rc.SetWriteDeadline(g.now().Add(streamWriteTimout))
		if _, err := io.WriteString(w, s); err != nil {
			return err
		}
		return rc.Flush()
	}
	fail := func(rep reply.Reply, res, code, msg string) {
		result = res
		if err := write(rep, errorLine(code, msg)); err != nil {
			result = "client_cancel"
		}
	}

	idle := time.NewTimer(g.cfg.StreamIdleTimeout)
	defer idle.Stop()
	maxT := time.NewTimer(g.cfg.StreamMaxDuration + g.streamGrace)
	defer maxT.Stop()

	var lastChunk time.Time
	rep := first
	for {
		switch st.Accept(rep) {
		case reply.Drop:
		case reply.Abort:
			terminal = rep.Kind == reply.KindAbort || rep.Kind == reply.KindEnd
			if rep.Kind == reply.KindAbort && rep.Chunk != "" {
				result = "upstream_error"
				if err := write(rep, "data: "+rep.Chunk+"\n\n"); err != nil {
					result = "client_cancel"
				}
			} else {
				fail(rep, "upstream_error", "stream_interrupted", "stream interrupted")
			}
			return terminal
		case reply.Deliver:
			if rep.Kind == reply.KindEnd {
				terminal = true
				result = "done"
				if err := write(rep, "data: [DONE]\n\n"); err != nil {
					result = "client_cancel"
				}
				return terminal
			}
			line := rep.Chunk
			if out, err := openai.RewriteModel([]byte(line), g.cfg.ModelName); err == nil {
				line = string(out)
			} // yagni: an invalid chunk is passed on unchanged
			if err := write(rep, "data: "+line+"\n\n"); err != nil {
				log.Info("stream write failed", "err", err)
				result = "client_cancel"
				return false
			}
			now := g.now()
			if lastChunk.IsZero() {
				g.sm.ttft.Observe(now.Sub(start).Seconds())
			} else {
				g.sm.interChunk.Observe(now.Sub(lastChunk).Seconds())
			}
			lastChunk = now
			g.sm.chunks.Inc()
			if !idle.Stop() {
				select {
				case <-idle.C:
				default:
				}
			}
			idle.Reset(g.cfg.StreamIdleTimeout)
		}
		select {
		case m, ok := <-ch:
			if !ok {
				fail(rep, "overflow", "stream_interrupted", "client too slow, stream interrupted")
				return false
			}
			rep = m
		case <-idle.C:
			fail(rep, "idle_timeout", "stream_idle_timeout", "no data from the backend for too long")
			return false
		case <-maxT.C:
			fail(rep, "timeout", "stream_timeout", "stream exceeded the maximum duration")
			return false
		case <-r.Context().Done():
			result = "client_cancel"
			return false
		}
	}
}
