// Package collector scrapes /metrics of each backend and writes the load
// snapshot (slots/load.go) to Redis. Backend URLs and served model names are
// secrets: nothing in this package logs or exports them — only backend names.
package collector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"github.com/valorjj/llm-gateway/internal/backend"
	"github.com/valorjj/llm-gateway/internal/slots"
)

const minInterval = 100 * time.Millisecond

// Options configures a Collector.
type Options struct {
	Backends []backend.Backend
	Redis    redis.UniversalClient
	Prefix   string
	// Interval is the default scrape interval; a backend's metrics_interval overrides it.
	Interval time.Duration
	// Timeout bounds one scrape. Zero means 0.8 × the backend's interval.
	Timeout    time.Duration
	Registerer prometheus.Registerer
	Logger     *slog.Logger
	// Client is the HTTP client; nil gets a default one.
	Client *http.Client
	// Tick returns the tick channel for interval d and a stop func. Nil uses time.Ticker.
	Tick func(d time.Duration) (<-chan time.Time, func())
	// Observe, if set, is called after every scrape with the backend name and
	// result (ok, error or missing). Tests use it to wait deterministically.
	Observe func(name, result string)
}

// Collector scrapes every backend in its own goroutine.
type Collector struct {
	o        Options
	scrapes  *prometheus.CounterVec
	duration *prometheus.HistogramVec
	load     *prometheus.GaugeVec
}

type target struct {
	b        backend.Backend
	interval time.Duration
	timeout  time.Duration
}

// New validates o and registers the collector's metrics.
func New(o Options) (*Collector, error) {
	if len(o.Backends) == 0 {
		return nil, errors.New("collector: no backends")
	}
	if o.Redis == nil || o.Logger == nil || o.Registerer == nil {
		return nil, errors.New("collector: Redis, Logger and Registerer are required")
	}
	if o.Client == nil {
		o.Client = &http.Client{}
	}
	if o.Tick == nil {
		o.Tick = func(d time.Duration) (<-chan time.Time, func()) {
			t := time.NewTicker(d)
			return t.C, t.Stop
		}
	}
	if _, err := targets(o); err != nil {
		return nil, err
	}
	c := &Collector{o: o}
	c.scrapes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "llmgw_collector_scrapes_total", Help: "Backend metric scrapes by result (ok, error, missing).",
	}, []string{"backend", "result"})
	c.duration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "llmgw_collector_scrape_seconds", Help: "Duration of one backend scrape including the Redis write.",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
	}, []string{"backend"})
	c.load = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "llmgw_collector_load", Help: "Last load value written to Redis per backend (metric=waiting|kv).",
	}, []string{"backend", "metric"})
	for _, col := range []prometheus.Collector{c.scrapes, c.duration, c.load} {
		if err := o.Registerer.Register(col); err != nil {
			return nil, fmt.Errorf("collector: register metrics: %w", err)
		}
	}
	for _, b := range o.Backends {
		for _, r := range []string{"ok", "error", "missing"} {
			c.scrapes.WithLabelValues(b.Name, r)
		}
		c.duration.WithLabelValues(b.Name)
	}
	return c, nil
}

func targets(o Options) ([]target, error) {
	if o.Interval <= 0 {
		return nil, errors.New("collector: interval must be positive")
	}
	var ts []target
	for _, b := range o.Backends {
		iv := b.ScrapeInterval(o.Interval)
		if iv < minInterval {
			return nil, fmt.Errorf("collector: backend %s: interval %v below %v", b.Name, iv, minInterval)
		}
		to := o.Timeout
		if to == 0 {
			to = time.Duration(float64(iv) * 0.8)
		}
		if to <= 0 || to >= iv {
			return nil, fmt.Errorf("collector: backend %s: timeout %v must be positive and below interval %v", b.Name, to, iv)
		}
		ts = append(ts, target{b: b, interval: iv, timeout: to})
	}
	return ts, nil
}

// Run scrapes until ctx ends and returns after every goroutine has stopped.
func (c *Collector) Run(ctx context.Context) {
	ts, _ := targets(c.o) // validated in New
	var wg sync.WaitGroup
	for _, t := range ts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.loop(ctx, t)
		}()
	}
	wg.Wait()
}

func (c *Collector) loop(ctx context.Context, t target) {
	tick, stop := c.o.Tick(t.interval)
	defer stop()
	for {
		c.scrapeOnce(ctx, t)
		select {
		case <-ctx.Done():
			return
		case <-tick:
		}
	}
}

func (c *Collector) scrapeOnce(ctx context.Context, t target) {
	if ctx.Err() != nil {
		return
	}
	start := time.Now()
	result := "ok"
	if err := c.scrape(ctx, t); err != nil {
		result = "error"
		if errors.Is(err, ErrMissing) {
			result = "missing"
		}
		if ctx.Err() == nil {
			// err texts carry the backend name only (backend.RequestError, Parse).
			c.o.Logger.Warn("scrape failed", "backend", t.b.Name, "result", result, "error", err.Error())
		}
	}
	c.duration.WithLabelValues(t.b.Name).Observe(time.Since(start).Seconds())
	c.scrapes.WithLabelValues(t.b.Name, result).Inc()
	if c.o.Observe != nil {
		c.o.Observe(t.b.Name, result)
	}
}

func (c *Collector) scrape(ctx context.Context, t target) error {
	ctx, cancel := context.WithTimeout(ctx, t.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, t.b.URL+"/metrics", nil)
	if err != nil {
		return backend.RequestError(t.b.Name, errors.New("bad request"))
	}
	resp, err := c.o.Client.Do(req)
	if err != nil {
		return backend.RequestError(t.b.Name, err)
	}
	defer resp.Body.Close() //nolint:errcheck // read-only body
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10)) // drain; body content is never kept
		return fmt.Errorf("backend %s: metrics status %d", t.b.Name, resp.StatusCode)
	}
	s, err := Parse(resp.Body)
	if err != nil {
		return fmt.Errorf("backend %s: %w", t.b.Name, err)
	}
	maxAge := 3 * t.interval
	waiting := int64(math.Round(math.Min(s.Waiting, math.MaxInt32)))
	if _, err := slots.StoreLoad(ctx, c.o.Redis, c.o.Prefix, t.b.Name, waiting, s.KV, maxAge); err != nil {
		return fmt.Errorf("backend %s: store load failed", t.b.Name) // go-redis text may name the Redis address
	}
	c.load.WithLabelValues(t.b.Name, "waiting").Set(float64(waiting))
	c.load.WithLabelValues(t.b.Name, "kv").Set(s.KV)
	return nil
}
