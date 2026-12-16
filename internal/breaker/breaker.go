// Package breaker is a circuit breaker shared by all workers through Redis
// (architecture.md §6): consecutive failures open it for a while and the
// backend drops out of the candidate list.
package breaker

import (
	"context"
	_ "embed"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed breaker.lua
var failSrc string

var failScript = redis.NewScript(failSrc)

// Breaker tracks failures per backend name.
type Breaker struct {
	rdb      redis.UniversalClient
	prefix   string
	failures int
	openFor  time.Duration
	window   time.Duration
}

// New returns a Breaker whose keys live under prefix. The circuit opens after
// failures consecutive failures, each within window of the previous one, and
// stays open for openFor.
func New(rdb redis.UniversalClient, prefix string, failures int, openFor, window time.Duration) *Breaker {
	return &Breaker{rdb: rdb, prefix: prefix, failures: failures, openFor: openFor, window: window}
}

func (b *Breaker) failKey(name string) string { return b.prefix + "cb:fail:" + name }
func (b *Breaker) openKey(name string) string { return b.prefix + "cb:open:" + name }

// Fail records a failure and reports whether it opened the circuit.
func (b *Breaker) Fail(ctx context.Context, name string) (bool, error) {
	n, err := failScript.Run(ctx, b.rdb, []string{b.failKey(name), b.openKey(name)},
		b.failures, b.openFor.Milliseconds(), b.window.Milliseconds()).Int()
	if err != nil {
		return false, fmt.Errorf("breaker fail: %w", err)
	}
	return n == 1, nil
}

// Success clears the failure count (an open circuit stays open until it expires).
func (b *Breaker) Success(ctx context.Context, name string) error {
	if err := b.rdb.Del(ctx, b.failKey(name)).Err(); err != nil {
		return fmt.Errorf("breaker success: %w", err)
	}
	return nil
}

// Open reports, for each name, whether its circuit is currently open.
func (b *Breaker) Open(ctx context.Context, names []string) (map[string]bool, error) {
	out := make(map[string]bool, len(names))
	if len(names) == 0 {
		return out, nil
	}
	keys := make([]string, len(names))
	for i, n := range names {
		keys[i] = b.openKey(n)
	}
	vals, err := b.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, fmt.Errorf("breaker open: %w", err)
	}
	for i, v := range vals {
		out[names[i]] = v != nil
	}
	return out, nil
}
