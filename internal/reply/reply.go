// Package reply carries worker responses back to the gateway pod that is
// waiting for them (architecture.md §4): workers LPUSH onto a per-pod list and a
// single dispatcher loop per gateway pod hands each reply to its waiter by id.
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

// Reply is a worker's answer to one job.
type Reply struct {
	ID       string `json:"id"`
	Status   int    `json:"status"`
	Body     []byte `json:"body"`
	Backend  string `json:"backend"`
	Attempts int    `json:"attempts"`
}

func listKey(prefix, pod string) string { return prefix + "replies:" + pod }

// Push puts r on pod's reply list and refreshes the list's TTL.
func Push(ctx context.Context, rdb redis.Cmdable, prefix, pod string, r Reply, ttl time.Duration) error {
	b, err := json.Marshal(r)
	if err != nil {
		return fmt.Errorf("reply: encode: %w", err)
	}
	key := listKey(prefix, pod)
	pipe := rdb.TxPipeline()
	pipe.LPush(ctx, key, b)
	pipe.Expire(ctx, key, ttl)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("reply: push: %w", err)
	}
	return nil
}

// Dispatcher reads this pod's reply list and routes replies to waiters.
type Dispatcher struct {
	rdb    redis.Cmdable
	key    string
	orphan prometheus.Counter
	ready  atomic.Bool

	mu      sync.Mutex
	waiters map[string]chan Reply
}

// NewDispatcher builds a dispatcher for pod. reg may be nil.
func NewDispatcher(rdb redis.Cmdable, prefix, pod string, reg prometheus.Registerer) *Dispatcher {
	d := &Dispatcher{
		rdb:     rdb,
		key:     listKey(prefix, pod),
		waiters: make(map[string]chan Reply),
		orphan: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "llmgw_gateway_orphan_replies_total",
			Help: "Replies that had no waiter (timed out, cancelled or duplicate).",
		}),
	}
	if reg != nil {
		reg.MustRegister(d.orphan)
	}
	return d
}

// Register announces interest in id. Call before enqueueing the job. The
// returned channel (buffer 1) receives at most one Reply; cancel must be called
// when the caller stops waiting.
func (d *Dispatcher) Register(id string) (<-chan Reply, func()) {
	ch := make(chan Reply, 1)
	d.mu.Lock()
	d.waiters[id] = ch
	d.mu.Unlock()
	cancel := func() {
		d.mu.Lock()
		if d.waiters[id] == ch {
			delete(d.waiters, id)
		}
		d.mu.Unlock()
	}
	return ch, cancel
}

// Ready reports whether the loop is running. It deliberately ignores Redis
// health: a gateway that cannot reach Redis should stay in the Service and
// answer 503 JSON rather than drop out and refuse connections (architecture.md §10).
func (d *Dispatcher) Ready() bool { return d.ready.Load() }

func (d *Dispatcher) deliver(r Reply) {
	d.mu.Lock()
	ch, ok := d.waiters[r.ID]
	if ok {
		delete(d.waiters, r.ID) // first reply wins; a duplicate becomes an orphan
	}
	d.mu.Unlock()
	if !ok {
		d.orphan.Inc()
		return
	}
	ch <- r // buffer 1 and removed from the map: never blocks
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
		var r Reply
		if err := json.Unmarshal([]byte(res[1]), &r); err != nil {
			d.orphan.Inc() // undecodable reply cannot be routed
			continue
		}
		d.deliver(r)
	}
	return nil
}
