package e2e

// End-to-end checks of metric-based routing (ADR-053 ~ 068): real mockllm
// handlers (with a queue and vLLM-named metrics), the collector running in
// this process on a short interval, a real Redis and a worker in either
// ROUTING_MODE. Waiting is done by polling with a deadline, never by sleeping
// for an assumed time.

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"github.com/valorjj/llm-gateway/internal/backend"
	"github.com/valorjj/llm-gateway/internal/collector"
	"github.com/valorjj/llm-gateway/internal/gateway"
	"github.com/valorjj/llm-gateway/internal/mockllm"
	"github.com/valorjj/llm-gateway/internal/queue"
	"github.com/valorjj/llm-gateway/internal/redistest"
	"github.com/valorjj/llm-gateway/internal/reply"
	"github.com/valorjj/llm-gateway/internal/worker"
)

const (
	scoreInterval = 100 * time.Millisecond // collector period; max_age = 3 x this
	scoreMaxAge   = 3 * scoreInterval
)

// scoreCluster: two mocks in the SAME tier. "slow" processes one request at a
// time and queues the rest, yet its configured slot limit is larger (the slot
// count overstates its real capacity); "fast" processes many at once. The
// slots rule sees more free slots on "slow", the metrics see its queue.
type scoreCluster struct {
	t        *testing.T
	rdb      *redis.Client
	prefix   string
	backends []backend.Backend
	gwURL    string
	hc       *http.Client
	wreg     *prometheus.Registry
}

func newScoreCluster(t *testing.T, mode string) *scoreCluster {
	t.Helper()
	rdb, prefix := redistest.New(t)
	c := &scoreCluster{t: t, rdb: rdb, prefix: prefix}
	c.hc = &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 100}, Timeout: 30 * time.Second}
	t.Cleanup(c.hc.CloseIdleConnections)

	specs := []struct {
		name  string
		conc  int // what the mock really processes at once
		q     int
		limit int // slot limit the gateway believes
	}{{"slow", 1, 32, 24}, {"fast", 32, 0, 8}}
	for i, s := range specs {
		m, err := mockllm.New(mockllm.Config{
			Model: mockModel, LatencyMS: 120, MaxConcurrency: s.conc, QueueMax: s.q, Seed: int64(i + 1),
		}, prometheus.NewRegistry())
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(m.Handler())
		t.Cleanup(srv.Close)
		c.backends = append(c.backends, backend.Backend{Name: s.name, URL: srv.URL, Model: mockModel, Tier: 1, MaxConcurrency: s.limit})
	}

	gwReg := prometheus.NewRegistry()
	disp := reply.NewDispatcher(rdb, prefix, "gw-score", gwReg)
	g := gateway.New(gateway.Config{PodName: "gw-score", ModelName: publicModel, MaxQueue: 1000,
		RequestTimeout: 20 * time.Second, MaxBodyBytes: 1 << 20,
		StreamIdleTimeout: time.Second, StreamMaxDuration: 3 * time.Second, Redis: rdb, KeyPrefix: prefix}, queue.New(rdb, prefix), disp, gwReg, quiet)
	dctx, dcancel := context.WithCancel(context.Background())
	ddone := make(chan struct{})
	go func() { _ = disp.Run(dctx); close(ddone) }()
	t.Cleanup(func() { dcancel(); <-ddone })
	redistest.Eventually(t, disp.Ready, 3*time.Second)
	srv := httptest.NewServer(g.Handler())
	t.Cleanup(srv.Close)
	c.gwURL = srv.URL

	c.wreg = prometheus.NewRegistry()
	w, err := worker.New(worker.Options{
		Redis: rdb, Prefix: prefix, PodName: "w-score", Backends: c.backends,
		Concurrency: 16, AttemptTimeout: 5 * time.Second, MaxAttempts: 3,
		BreakerFailures: 5, BreakerOpen: time.Second, BreakerWindow: 10 * time.Second,
		HeartbeatInterval: 100 * time.Millisecond, ClaimMinIdle: 400 * time.Millisecond, MaxDeliveries: 5,
		ReplyTTL: time.Minute, ConsumerGCInterval: time.Minute, ConsumerGCIdle: time.Hour, ShutdownTimeout: 10 * time.Second,
		Registerer: c.wreg, Logger: quiet,
		StreamIdleTimeout: time.Second, StreamMaxDuration: 3 * time.Second, SlotLease: 2 * time.Second, CancelPollInterval: 100 * time.Millisecond,
		RoutingMode: mode, ScoreWeights: [3]float64{1, 1, 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	wctx, wcancel := context.WithCancel(context.Background())
	wdone := make(chan struct{})
	go func() { _ = w.Run(wctx); close(wdone) }()
	t.Cleanup(func() { wcancel(); <-wdone })
	return c
}

// startCollector runs the collector in-process; the returned func stops it and
// waits for its goroutines. Cleanup also stops it, so calling stop is optional.
func (c *scoreCluster) startCollector() (stop func()) {
	c.t.Helper()
	col, err := collector.New(collector.Options{
		Backends: c.backends, Redis: c.rdb, Prefix: c.prefix, Interval: scoreInterval,
		Registerer: prometheus.NewRegistry(), Logger: quiet,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { col.Run(ctx); close(done) }()
	var once sync.Once
	stop = func() { once.Do(func() { cancel(); <-done }) }
	c.t.Cleanup(stop)
	// Wait until every backend has a snapshot.
	redistest.Eventually(c.t, c.hasSnapshots, 5*time.Second)
	return stop
}

func (c *scoreCluster) hasSnapshots() bool {
	for _, b := range c.backends {
		if n, err := c.rdb.Exists(context.Background(), c.prefix+"load:"+b.Name).Result(); err != nil || n == 0 {
			return false
		}
	}
	return true
}

func (c *scoreCluster) noSnapshots() bool {
	for _, b := range c.backends {
		if n, err := c.rdb.Exists(context.Background(), c.prefix+"load:"+b.Name).Result(); err != nil || n != 0 {
			return false
		}
	}
	return true
}

func (c *scoreCluster) chat(content string) result {
	cl := &cluster{t: c.t, gwURL: c.gwURL, hc: c.hc}
	return cl.chat(content)
}

// run sends total requests keeping `par` in flight, and returns how many each
// backend served. Every request must succeed.
func (c *scoreCluster) run(total, par int, tag string) map[string]int {
	c.t.Helper()
	out := make([]result, total)
	var next atomic.Int64
	var wg sync.WaitGroup
	for p := 0; p < par; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= total {
					return
				}
				out[i] = c.chat(fmt.Sprintf("%s-%d", tag, i))
			}
		}()
	}
	wg.Wait()
	for i, r := range out {
		if r.code != 200 {
			c.t.Fatalf("request %d: code=%d body=%s", i, r.code, r.body)
		}
	}
	return countBackends(out)
}

func (c *scoreCluster) picks(by string) float64 {
	return metric(c.t, "llmgw_worker_picks_total", map[string]string{"by": by}, c.wreg)
}

// (1) With the same requests, score mode sends a smaller share to the backend
// that queues than slots mode does.
func TestScoreAvoidsQueuedBackend(t *testing.T) {
	const total, par = 48, 16
	share := map[string]float64{}
	for _, mode := range []string{worker.RoutingSlots, worker.RoutingScore} {
		c := newScoreCluster(t, mode)
		c.startCollector()
		by := c.run(total, par, "mix")
		share[mode] = float64(by["slow"]) / total
		t.Logf("mode=%s distribution=%v picks score=%v slots=%v", mode, by, c.picks("score"), c.picks("slots"))
		if mode == worker.RoutingScore && c.picks("score") == 0 {
			t.Fatal("score mode never chose by score")
		}
	}
	// Slots mode follows the (overstated) free slots, so the queued backend
	// gets most requests; the margins are wide on purpose (observed: ~1.0 vs ~0.25).
	if share[worker.RoutingSlots] < 0.6 {
		t.Fatalf("slots-mode share of the queued backend = %.2f, expected most requests", share[worker.RoutingSlots])
	}
	if share[worker.RoutingScore] > share[worker.RoutingSlots]-0.15 {
		t.Fatalf("queued backend share: score %.2f vs slots %.2f (want score lower by >= 0.15)", share[worker.RoutingScore], share[worker.RoutingSlots])
	}
}

// (2) Stopping the collector lets the snapshots expire (max_age) and the worker
// falls back to the slots rule: picks{by=slots} rises.
func TestStoppedCollectorFallsBackToSlots(t *testing.T) {
	c := newScoreCluster(t, worker.RoutingScore)
	stop := c.startCollector()

	// While the collector runs, a pick is made by score.
	redistest.Eventually(t, func() bool {
		if r := c.chat("warm"); r.code != 200 {
			t.Fatalf("code=%d body=%s", r.code, r.body)
		}
		return c.picks("score") > 0
	}, 5*time.Second)
	if got := c.picks("slots"); got != 0 {
		t.Fatalf("picks by slots = %v while the collector is running", got)
	}

	stop()
	// The snapshot keys expire on their own (TTL = max_age).
	redistest.Eventually(t, c.noSnapshots, 10*scoreMaxAge+2*time.Second)
	before, scoreBefore := c.picks("slots"), c.picks("score")
	if r := c.chat("after-stop"); r.code != 200 {
		t.Fatalf("code=%d body=%s", r.code, r.body)
	}
	if got := c.picks("slots"); got != before+1 {
		t.Fatalf("picks by slots %v -> %v, want +1 after the collector stopped", before, got)
	}
	if got := c.picks("score"); got != scoreBefore {
		t.Fatalf("picks by score rose %v -> %v after the collector stopped", scoreBefore, got)
	}
}

// (3) The default mode (slots) ignores metrics even while they are fresh.
func TestSlotsModeIgnoresMetrics(t *testing.T) {
	c := newScoreCluster(t, "") // empty = default
	c.startCollector()
	by := c.run(24, 8, "dflt")
	if c.picks("score") != 0 {
		t.Fatalf("default mode picked by score %v times", c.picks("score"))
	}
	if got := c.picks("slots"); got < 24 {
		t.Fatalf("picks by slots = %v, want >= 24 (distribution %v)", got, by)
	}
}
