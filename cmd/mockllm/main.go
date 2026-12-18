// Command mockllm is the mockllm process skeleton: config, /healthz, /metrics, graceful shutdown.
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

	"github.com/valorjj/llm-gateway/internal/config"
	"github.com/valorjj/llm-gateway/internal/mockllm"
)

type settings struct {
	listenAddr string
	logLevel   string
	mock       mockllm.Config
}

func load() (settings, error) {
	l := config.NewLoader()
	s := settings{
		listenAddr: l.String("LISTEN_ADDR", ":8000"),
		logLevel:   l.String("LOG_LEVEL", "info"),
		mock: mockllm.Config{
			Model:            l.String("MOCK_MODEL", "mock-model"),
			LatencyMS:        l.Int("MOCK_LATENCY_MS", 200),
			JitterMS:         l.Int("MOCK_LATENCY_JITTER_MS", 50),
			PerTokenMS:       l.Int("MOCK_PER_TOKEN_MS", 5),
			MaxConcurrency:   l.Int("MOCK_MAX_CONCURRENCY", 16),
			FailRate:         l.Float("MOCK_FAIL_RATE", 0),
			Seed:             int64(l.Int("MOCK_SEED", 1)),
			QueueMax:         l.Int("MOCK_QUEUE_MAX", 0),
			KVCapacityTokens: l.Int("MOCK_KV_CAPACITY_TOKENS", 4096),
		},
	}
	if s.mock.KVCapacityTokens < 1 {
		l.Errorf("MOCK_KV_CAPACITY_TOKENS: must be >= 1")
	}
	if err := s.mock.Validate(); err != nil {
		l.Errorf("%v", err)
	}
	return s, l.Err()
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "mockllm:", err)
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
	mock, err := mockllm.New(s.mock, reg)
	if err != nil {
		return fmt.Errorf("mockllm: %w", err)
	}
	srv := &http.Server{Addr: s.listenAddr, Handler: mock.Handler(), ReadHeaderTimeout: 5 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	log.Info("listening", "addr", s.listenAddr)

	select {
	case err := <-errc:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
	}
	log.Info("shutting down")
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("shutdown: %w", err)
	}
	return nil
}
