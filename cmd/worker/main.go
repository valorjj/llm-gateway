// Command worker reads jobs from the Redis queue and calls the LLM backends.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"

	"github.com/valorjj/llm-gateway/internal/backend"
	"github.com/valorjj/llm-gateway/internal/config"
	"github.com/valorjj/llm-gateway/internal/worker"
)

const keyPrefix = "llmgw:"

type settings struct {
	listenAddr string
	logLevel   string
	redisAddr  string
	opts       worker.Options // Redis, Registerer and Logger are filled in by run
}

// load reads and validates the environment (architecture.md §8). The
// returned error never contains a backend URL.
func load() (settings, error) {
	l := config.NewLoader()
	pod, _ := os.Hostname() //nolint:errcheck // an empty name is rejected below
	s := settings{
		listenAddr: l.String("LISTEN_ADDR", ":8001"),
		logLevel:   l.String("LOG_LEVEL", "info"),
		redisAddr:  l.Required("REDIS_ADDR"),
	}
	rawBackends := l.Required("BACKENDS")
	o := &s.opts
	o.Prefix = keyPrefix
	o.PodName = l.String("POD_NAME", pod)
	o.Concurrency = l.Int("WORKER_CONCURRENCY", 4)
	o.AttemptTimeout = l.Duration("ATTEMPT_TIMEOUT", 30*time.Second)
	o.MaxAttempts = l.Int("MAX_ATTEMPTS", 3)
	o.BreakerFailures = l.Int("BREAKER_FAILURES", 5)
	o.BreakerOpen = l.Duration("BREAKER_OPEN", 10*time.Second)
	o.BreakerWindow = l.Duration("BREAKER_WINDOW", 60*time.Second)
	o.HeartbeatInterval = l.Duration("HEARTBEAT_INTERVAL", 5*time.Second)
	o.ClaimMinIdle = l.Duration("CLAIM_MIN_IDLE", 15*time.Second)
	o.MaxDeliveries = int64(l.Int("MAX_DELIVERIES", 3))
	o.ReplyTTL = l.Duration("REPLY_TTL", 60*time.Second)
	o.ConsumerGCInterval = l.Duration("CONSUMER_GC_INTERVAL", time.Minute)
	o.ConsumerGCIdle = l.Duration("CONSUMER_GC_IDLE", 10*time.Minute)
	o.ShutdownTimeout = l.Duration("SHUTDOWN_TIMEOUT", 40*time.Second)
	o.StreamIdleTimeout = l.Duration("STREAM_IDLE_TIMEOUT", 10*time.Second)
	o.StreamMaxDuration = l.Duration("STREAM_MAX_DURATION", 35*time.Second)
	o.SlotLease = l.Duration("SLOT_LEASE", 15*time.Second)
	o.CancelPollInterval = l.Duration("CANCEL_POLL_INTERVAL", time.Second)
	o.RoutingMode = l.String("ROUTING_MODE", worker.RoutingSlots)
	rawWeights := l.String("SCORE_WEIGHTS", "1,1,1")
	if o.PodName == "" {
		l.Errorf("POD_NAME: empty and hostname unavailable")
	}
	if err := l.Err(); err != nil {
		return s, err
	}
	w, err := worker.ParseScoreWeights(rawWeights)
	if err != nil {
		return s, err
	}
	o.ScoreWeights = w
	backends, err := backend.ParseList(rawBackends, os.Getenv)
	if err != nil {
		return s, fmt.Errorf("BACKENDS: %w", err)
	}
	o.Backends = backends
	if err := o.Validate(); err != nil {
		return s, err
	}
	return s, nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "worker:", err)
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

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	rdb := redis.NewClient(&redis.Options{Addr: s.redisAddr})
	defer rdb.Close() //nolint:errcheck // process is exiting
	s.opts.Redis = rdb
	s.opts.Registerer = reg
	s.opts.Logger = log
	w, err := worker.New(s.opts)
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(rw http.ResponseWriter, _ *http.Request) { rw.WriteHeader(http.StatusOK) })
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	srv := &http.Server{Addr: s.listenAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	runDone := make(chan error, 1)
	go func() { runDone <- w.Run(ctx) }()
	log.Info("worker started", "addr", s.listenAddr, "pod", s.opts.PodName,
		"backends", len(s.opts.Backends), "concurrency", s.opts.Concurrency)

	var runErr error
	select {
	case err := <-errc:
		stop()
		<-runDone
		return fmt.Errorf("serve: %w", err)
	case runErr = <-runDone:
	}
	// Run returns only after the graceful stop; /metrics stays up until then.
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("shutdown: %w", err)
	}
	log.Info("worker stopped")
	return runErr
}
