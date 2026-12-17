package gateway

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

// statsTimeout bounds the Redis call made while Prometheus scrapes (architecture.md §15.2).
const statsTimeout = time.Second

// groupStatser is what queueCollector needs from *queue.Queue.
type groupStatser interface {
	GroupStats(ctx context.Context) (lag, pending int64, err error)
}

// queueCollector exposes the group's lag and pending as gauges, read at scrape
// time. On failure no value is emitted for that scrape and errors is bumped.
type queueCollector struct {
	q       groupStatser
	errors  prometheus.Counter
	lagDesc *prometheus.Desc
	pendDsc *prometheus.Desc
}

func newQueueCollector(q groupStatser, errs prometheus.Counter) *queueCollector {
	return &queueCollector{
		q: q, errors: errs,
		lagDesc: prometheus.NewDesc("llmgw_queue_lag", "Entries not yet delivered to the worker group.", nil, nil),
		pendDsc: prometheus.NewDesc("llmgw_queue_pending", "Entries delivered to a worker but not yet acknowledged.", nil, nil),
	}
}

func (c *queueCollector) Describe(ch chan<- *prometheus.Desc) { ch <- c.lagDesc; ch <- c.pendDsc }

func (c *queueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), statsTimeout)
	defer cancel()
	lag, pending, err := c.q.GroupStats(ctx)
	if err != nil {
		c.errors.Inc()
		return
	}
	ch <- prometheus.MustNewConstMetric(c.lagDesc, prometheus.GaugeValue, float64(lag))
	ch <- prometheus.MustNewConstMetric(c.pendDsc, prometheus.GaugeValue, float64(pending))
}

// PoolStatser is implemented by *redis.Client.
type PoolStatser interface {
	PoolStats() *redis.PoolStats
}

type poolCollector struct {
	src                    PoolStatser
	hits, misses, timeouts *prometheus.Desc
	total, idle            *prometheus.Desc
}

// NewRedisPoolCollector exposes go-redis connection pool statistics (ADR-025).
func NewRedisPoolCollector(src PoolStatser) prometheus.Collector {
	d := func(name, help string) *prometheus.Desc { return prometheus.NewDesc(name, help, nil, nil) }
	return &poolCollector{
		src:      src,
		hits:     d("llmgw_gateway_redis_pool_hits_total", "Times a free pooled connection was found."),
		misses:   d("llmgw_gateway_redis_pool_misses_total", "Times no free pooled connection was found."),
		timeouts: d("llmgw_gateway_redis_pool_timeouts_total", "Times waiting for a pooled connection timed out."),
		total:    d("llmgw_gateway_redis_pool_total_conns", "Connections in the pool."),
		idle:     d("llmgw_gateway_redis_pool_idle_conns", "Idle connections in the pool."),
	}
}

func (c *poolCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.hits
	ch <- c.misses
	ch <- c.timeouts
	ch <- c.total
	ch <- c.idle
}

func (c *poolCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.src.PoolStats()
	ch <- prometheus.MustNewConstMetric(c.hits, prometheus.CounterValue, float64(s.Hits))
	ch <- prometheus.MustNewConstMetric(c.misses, prometheus.CounterValue, float64(s.Misses))
	ch <- prometheus.MustNewConstMetric(c.timeouts, prometheus.CounterValue, float64(s.Timeouts))
	ch <- prometheus.MustNewConstMetric(c.total, prometheus.GaugeValue, float64(s.TotalConns))
	ch <- prometheus.MustNewConstMetric(c.idle, prometheus.GaugeValue, float64(s.IdleConns))
}
