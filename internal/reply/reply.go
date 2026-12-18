// Package reply carries worker responses back to the gateway pod that is
// waiting for them (architecture.md §4): workers RPUSH onto a per-pod list and a
// single dispatcher loop per gateway pod (BLPOP, so FIFO) hands each message to
// its waiter by id. Streaming adds chunk / end / abort messages (ADR-037, 040).
package reply

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

// Message kinds. The empty kind is a complete (non-streamed) response.
const (
	KindFull  = ""
	KindChunk = "chunk"
	KindEnd   = "end"
	KindAbort = "abort"
)

// Reply is one message from a worker for one job: a complete response
// (Kind "") or, for streams, a chunk, the end marker or an abort.
type Reply struct {
	ID       string `json:"id"`
	Status   int    `json:"status"`
	Body     []byte `json:"body"`
	Backend  string `json:"backend"`
	Attempts int    `json:"attempts"`

	Kind  string `json:"kind,omitempty"`
	Seq   int64  `json:"seq,omitempty"`   // 0-based position within the stream
	Epoch int64  `json:"epoch,omitempty"` // delivery count of the job that produced it
	// Chunk is the content after "data:" of one SSE line, as is. For an abort
	// it is the error JSON.
	Chunk string `json:"chunk,omitempty"`
}

// Terminal reports whether r ends the wait: a complete response, end or abort.
func (r Reply) Terminal() bool { return r.Kind != KindChunk }

func listKey(prefix, pod string) string { return prefix + "replies:" + pod }

func markerKey(prefix, id string) string { return prefix + "stream:" + id }
func cancelKey(prefix, id string) string { return prefix + "cancel:" + id }

// Push puts r on the tail of pod's reply list and refreshes the list's TTL.
func Push(ctx context.Context, rdb redis.Cmdable, prefix, pod string, r Reply, ttl time.Duration) error {
	b, err := json.Marshal(r)
	if err != nil {
		return fmt.Errorf("reply: encode: %w", err)
	}
	key := listKey(prefix, pod)
	pipe := rdb.TxPipeline()
	pipe.RPush(ctx, key, b)
	pipe.Expire(ctx, key, ttl)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("reply: push: %w", err)
	}
	return nil
}

// PushChunk appends one stream message (chunk, end or abort) to pod's list.
// It uses a plain pipeline (not MULTI): the messages of one stream come from a
// single goroutine, so only per-call ordering matters. The Seq 0 message also
// writes the stream marker stream:{id} = epoch with the same TTL, so a worker
// that takes over after a crash can see that the stream had started (ADR-041).
func PushChunk(ctx context.Context, rdb redis.Cmdable, prefix, pod string, r Reply, ttl time.Duration) error {
	b, err := json.Marshal(r)
	if err != nil {
		return fmt.Errorf("reply: encode: %w", err)
	}
	key := listKey(prefix, pod)
	pipe := rdb.Pipeline()
	pipe.RPush(ctx, key, b)
	pipe.Expire(ctx, key, ttl)
	if r.Seq == 0 {
		pipe.Set(ctx, markerKey(prefix, r.ID), r.Epoch, ttl)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("reply: push chunk: %w", err)
	}
	return nil
}

// StreamStarted reports whether a Seq 0 message was ever pushed for id.
func StreamStarted(ctx context.Context, rdb redis.Cmdable, prefix, id string) (bool, error) {
	n, err := rdb.Exists(ctx, markerKey(prefix, id)).Result()
	if err != nil {
		return false, fmt.Errorf("reply: stream marker: %w", err)
	}
	return n > 0, nil
}

// SetCancel tells workers that nobody waits for id any more.
func SetCancel(ctx context.Context, rdb redis.Cmdable, prefix, id string, ttl time.Duration) error {
	if err := rdb.Set(ctx, cancelKey(prefix, id), "1", ttl).Err(); err != nil {
		return fmt.Errorf("reply: set cancel: %w", err)
	}
	return nil
}

// Cancelled reports whether SetCancel was called for id.
func Cancelled(ctx context.Context, rdb redis.Cmdable, prefix, id string) (bool, error) {
	n, err := rdb.Exists(ctx, cancelKey(prefix, id)).Result()
	if err != nil {
		return false, fmt.Errorf("reply: cancel flag: %w", err)
	}
	return n > 0, nil
}

// Dispatcher reads this pod's reply list and routes messages to waiters.
type Dispatcher struct {
	rdb          redis.Cmdable
	key          string
	orphan       prometheus.Counter // complete responses without a waiter
	orphanChunks prometheus.Counter // chunk / end / abort messages without a waiter
	pops         prometheus.Counter // messages taken off the list (ADR-048)
	overflow     prometheus.Counter // stream waiters dropped because their buffer was full
	ready        atomic.Bool

	mu      sync.Mutex
	waiters map[string]*waiter
}

type waiter struct {
	ch     chan Reply
	stream bool
}

// NewDispatcher builds a dispatcher for pod. reg may be nil.
func NewDispatcher(rdb redis.Cmdable, prefix, pod string, reg prometheus.Registerer) *Dispatcher {
	d := &Dispatcher{
		rdb:     rdb,
		key:     listKey(prefix, pod),
		waiters: make(map[string]*waiter),
		orphan: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "llmgw_gateway_orphan_replies_total",
			Help: "Complete replies that had no waiter (timed out, cancelled or duplicate).",
		}),
		orphanChunks: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "llmgw_gateway_orphan_chunks_total",
			Help: "Stream chunks and end/abort messages that had no waiter.",
		}),
		pops: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "llmgw_gateway_dispatcher_pops_total",
			Help: "Messages the dispatcher took off the reply list.",
		}),
		overflow: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "llmgw_gateway_stream_overflow_total",
			Help: "Stream waiters closed because their buffer was full.",
		}),
	}
	if reg != nil {
		reg.MustRegister(d.orphan, d.orphanChunks, d.pops, d.overflow)
	}
	return d
}

// Register announces interest in id. Call before enqueueing the job. The
// returned channel (buffer 1) receives at most one Reply; cancel must be called
// when the caller stops waiting.
func (d *Dispatcher) Register(id string) (<-chan Reply, func()) {
	return d.register(id, 1, false)
}

// RegisterStream is Register for a streamed answer: the channel (buffer buf,
// at least 1) receives every message of the stream. The waiter is removed when
// an end, abort or complete response arrives. If the buffer is full when a
// message arrives the waiter is removed and the channel is closed, so a
// receiver that sees the channel closed without a terminal message must treat
// it as overflow. Sending never blocks the dispatcher.
func (d *Dispatcher) RegisterStream(id string, buf int) (<-chan Reply, func()) {
	if buf < 1 {
		buf = 1
	}
	return d.register(id, buf, true)
}

func (d *Dispatcher) register(id string, buf int, stream bool) (<-chan Reply, func()) {
	w := &waiter{ch: make(chan Reply, buf), stream: stream}
	d.mu.Lock()
	d.waiters[id] = w
	d.mu.Unlock()
	cancel := func() {
		d.mu.Lock()
		if d.waiters[id] == w {
			delete(d.waiters, id)
		}
		d.mu.Unlock()
	}
	return w.ch, cancel
}

// Ready reports whether the loop is running. It deliberately ignores Redis
// health: a gateway that cannot reach Redis should stay in the Service and
// answer 503 JSON rather than drop out and refuse connections (architecture.md §10).
func (d *Dispatcher) Ready() bool { return d.ready.Load() }

// deliver is called only from Run's goroutine, which is the sole sender and
// the sole closer of waiter channels; both happen under mu together with the
// removal from the map, so a channel is closed at most once and never sent to
// after that.
func (d *Dispatcher) deliver(r Reply) {
	d.mu.Lock()
	w, ok := d.waiters[r.ID]
	if !ok {
		d.mu.Unlock()
		if r.Kind == KindFull {
			d.orphan.Inc()
		} else {
			d.orphanChunks.Inc()
		}
		return
	}
	if !w.stream || r.Terminal() {
		delete(d.waiters, r.ID) // first reply wins; a duplicate becomes an orphan
	}
	if !w.stream {
		d.mu.Unlock()
		w.ch <- r // buffer 1 and removed from the map: never blocks
		return
	}
	select {
	case w.ch <- r:
		d.mu.Unlock()
	default:
		delete(d.waiters, r.ID)
		close(w.ch)
		d.mu.Unlock()
		d.overflow.Inc()
	}
}

// Run loops until ctx is cancelled (returns nil then).
func (d *Dispatcher) Run(ctx context.Context) error {
	d.ready.Store(true)
	defer d.ready.Store(false)
	for ctx.Err() == nil {
		res, err := d.rdb.BLPop(ctx, time.Second, d.key).Result()
		if ctx.Err() != nil {
			break
		}
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			select {
			case <-ctx.Done():
			case <-time.After(200 * time.Millisecond): // back off on Redis errors
			}
			continue
		}
		d.pops.Inc()
		var r Reply
		if err := json.Unmarshal([]byte(res[1]), &r); err != nil {
			d.orphan.Inc() // undecodable reply cannot be routed
			continue
		}
		d.deliver(r)
	}
	return nil
}

// Action is what a receiver does with a message, as decided by StreamState.
type Action int

const (
	// Deliver: pass the message on to the client.
	Deliver Action = iota
	// Drop: ignore the message (duplicate or from an older worker).
	Drop
	// Abort: end the stream with an error. If the message itself is an abort
	// (Kind == KindAbort) its Chunk holds the error JSON; otherwise a gap was
	// detected and the caller writes its own stream_interrupted error.
	Abort
)

func (a Action) String() string {
	switch a {
	case Deliver:
		return "deliver"
	case Drop:
		return "drop"
	default:
		return "abort"
	}
}

// StreamState is the gateway's receive rule for one stream (pure logic, no
// locking: one goroutine owns it). The epoch of the first message is the
// reference. A lower epoch is an old worker and is dropped. A higher epoch can
// only be an abort (a worker that took the job over and saw the stream marker);
// anything else from it is dropped. Within the epoch Seq must be consecutive:
// smaller is a duplicate (drop), larger is a gap (abort).
type StreamState struct {
	started bool
	epoch   int64
	next    int64
}

// Accept judges the next message received for the stream.
func (s *StreamState) Accept(r Reply) Action {
	if !s.started {
		s.started = true
		s.epoch = r.Epoch
		switch {
		case r.Kind == KindAbort:
			return Abort
		case r.Seq > 0:
			return Abort // the beginning is missing
		}
		s.next = r.Seq + 1
		return Deliver
	}
	switch {
	case r.Epoch < s.epoch:
		return Drop
	case r.Epoch > s.epoch:
		if r.Kind == KindAbort {
			return Abort
		}
		return Drop
	}
	if r.Kind == KindAbort {
		return Abort
	}
	switch {
	case r.Kind == KindFull:
		return Drop // a complete response is only valid as the first message
	case r.Seq < s.next:
		return Drop
	case r.Seq > s.next:
		return Abort
	}
	s.next++
	return Deliver
}
