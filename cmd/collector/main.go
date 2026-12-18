// Command collector reads /metrics of every backend and writes the load
// snapshot that workers use to pick a backend (architecture.md §5).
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
	"github.com/valorjj/llm-gateway/internal/collector"
	"github.com/valorjj/llm-gateway/internal/config"
)

const keyPrefix = "llmgw:"

type settings struct {
	listenAddr string
	logLevel   string
	redisAddr  string
	opts       collector.Options // Redis, Registerer and Logger are filled in by run
}

// load reads and validates the environment. The returned error never
// contains a backend URL or model name.
func load() (settings, error) {
	l := config.NewLoader()
	s := settings{
		listenAddr: l.String("LISTEN_ADDR", ":8001"),
		logLevel:   l.String("LOG_LEVEL", "info"),
		redisAddr:  l.Required("REDIS_ADDR"),
	}
	rawBackends := l.Required("BACKENDS")
	s.opts.Prefix = keyPrefix
	s.opts.Interval = l.Duration("COLLECT_INTERVAL", 500*time.Millisecond)
	s.opts.Timeout = l.Duration("COLLECT_TIMEOUT", 0) // 0 = 0.8 × each backend's interval
	if err := l.Err(); err != nil {
		return s, err
	}
	backends, err := backend.ParseList(rawBackends, os.Getenv)
	if err != nil {
		return s, fmt.Errorf("BACKENDS: %w", err)
	}
	s.opts.Backends = backends
	return s, nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "collector:", err)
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
	c, err := collector.New(s.opts) // also validates intervals and timeouts
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(rw http.ResponseWriter, _ *http.Request) { rw.WriteHeader(http.StatusOK) })
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	srv := &http.Server{Addr: s.listenAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	runDone := make(chan struct{})
	go func() { c.Run(ctx); close(runDone) }()
	log.Info("collector started", "addr", s.listenAddr, "backends", len(s.opts.Backends))

	select {
	case err := <-errc:
		stop()
		<-runDone
		return fmt.Errorf("serve: %w", err)
	case <-runDone:
	}
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("shutdown: %w", err)
	}
	log.Info("collector stopped")
	return nil
}
