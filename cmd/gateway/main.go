// Command gateway is the gateway process: OpenAI-compatible HTTP entry that
// queues requests in Redis and returns the worker's reply (architecture.md §2).
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/redis/go-redis/v9"

	"github.com/valorjj/llm-gateway/internal/config"
	"github.com/valorjj/llm-gateway/internal/gateway"
	"github.com/valorjj/llm-gateway/internal/queue"
	"github.com/valorjj/llm-gateway/internal/reply"
)

const (
	keyPrefix    = "llmgw:"
	redisPoolMax = 32 // yagni: fixed; connections stay constant regardless of request count (ADR-014)
)

type settings struct {
	listenAddr    string
	metricsAddr   string
	logLevel      string
	redisAddr     string
	shutdownDelay time.Duration
	gw            gateway.Config
}

func load() (settings, error) {
	l := config.NewLoader()
	host, _ := os.Hostname() // fallback only; empty is rejected below
	s := settings{
		listenAddr:    l.String("LISTEN_ADDR", ":8000"),
		metricsAddr:   l.String("METRICS_ADDR", ":8002"),
		logLevel:      l.String("LOG_LEVEL", "info"),
		redisAddr:     l.Required("REDIS_ADDR"),
		shutdownDelay: l.Duration("SHUTDOWN_DELAY", 5*time.Second),
	}
	s.gw = gateway.Config{
		PodName:        l.String("POD_NAME", host),
		ModelName:      l.String("MODEL_NAME", "llmgw-default"),
		MaxQueue:       int64(l.Int("MAX_QUEUE", 200)),
		RequestTimeout: l.Duration("REQUEST_TIMEOUT", 60*time.Second),
		MaxBodyBytes:   int64(l.Int("MAX_BODY_BYTES", 1048576)),

		StreamIdleTimeout: l.Duration("STREAM_IDLE_TIMEOUT", 10*time.Second),
		StreamMaxDuration: l.Duration("STREAM_MAX_DURATION", 35*time.Second),
	}
	if s.gw.PodName == "" {
		l.Errorf("POD_NAME: empty and hostname unavailable")
	}
	if s.gw.MaxQueue < 1 {
		l.Errorf("MAX_QUEUE: must be >= 1")
	}
	if s.gw.RequestTimeout <= 0 {
		l.Errorf("REQUEST_TIMEOUT: must be > 0")
	}
	if s.gw.MaxBodyBytes < 1 {
		l.Errorf("MAX_BODY_BYTES: must be >= 1")
	}
	if s.gw.StreamIdleTimeout <= 0 {
		l.Errorf("STREAM_IDLE_TIMEOUT: must be > 0")
	}
	if s.gw.StreamMaxDuration <= s.gw.StreamIdleTimeout {
		l.Errorf("STREAM_MAX_DURATION: must be > STREAM_IDLE_TIMEOUT")
	}
	if s.metricsAddr == s.listenAddr {
		l.Errorf("METRICS_ADDR: must differ from LISTEN_ADDR (%s)", s.listenAddr)
	}
	if s.shutdownDelay < 0 {
		l.Errorf("SHUTDOWN_DELAY: must be >= 0")
	}
	return s, l.Err()
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "gateway:", err)
		os.Exit(1)
	}
}

func run() error {
	s, err := load()
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(s.logLevel)); err != nil {
		return fmt.Errorf("config: LOG_LEVEL: %w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))

	rdb := redis.NewClient(&redis.Options{Addr: s.redisAddr, PoolSize: redisPoolMax})
	defer rdb.Close() //nolint:errcheck // process is exiting

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	reg.MustRegister(gateway.NewRedisPoolCollector(rdb))
	s.gw.Redis, s.gw.KeyPrefix = rdb, keyPrefix
	disp := reply.NewDispatcher(rdb, keyPrefix, s.gw.PodName, reg)
	g := gateway.New(s.gw, queue.New(rdb, keyPrefix), disp, reg, log)

	ln, err := net.Listen("tcp", s.listenAddr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	mln, err := net.Listen("tcp", s.metricsAddr)
	if err != nil {
		_ = ln.Close() // best effort; the process is exiting
		return fmt.Errorf("listen metrics: %w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	log.Info("listening", "addr", s.listenAddr, "metrics_addr", s.metricsAddr, "pod", s.gw.PodName)
	// An in-flight request may wait REQUEST_TIMEOUT for its first message and
	// then stream for up to STREAM_MAX_DURATION (+5s the gateway allows over the
	// worker); add slack for writing the last bytes.
	return g.Serve(ctx, ln, mln, s.shutdownDelay, s.gw.RequestTimeout+s.gw.StreamMaxDuration+5*time.Second)
}
