package breaker

import (
	"context"
	"testing"
	"time"

	"github.com/valorjj/llm-gateway/internal/redistest"
)

func fail(t *testing.T, b *Breaker, name string) bool {
	t.Helper()
	opened, err := b.Fail(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	return opened
}

func isOpen(t *testing.T, b *Breaker, name string) bool {
	t.Helper()
	m, err := b.Open(context.Background(), []string{name})
	if err != nil {
		t.Fatal(err)
	}
	return m[name]
}

func TestOpensAfterConsecutiveFailures(t *testing.T) {
	rdb, p := redistest.New(t)
	b := New(rdb, p, 3, 100*time.Millisecond, 10*time.Second)
	if fail(t, b, "x") || fail(t, b, "x") {
		t.Fatal("opened too early")
	}
	if isOpen(t, b, "x") {
		t.Fatal("open too early")
	}
	if !fail(t, b, "x") {
		t.Fatal("3rd failure should open")
	}
	if !isOpen(t, b, "x") {
		t.Fatal("should be open")
	}
	redistest.Eventually(t, func() bool { return !isOpen(t, b, "x") }, 2*time.Second)
	// Counter was cleared on open: needs 3 again.
	if fail(t, b, "x") || fail(t, b, "x") {
		t.Fatal("counter not cleared after open")
	}
}

func TestOpenMapAndIsolation(t *testing.T) {
	rdb, p := redistest.New(t)
	b := New(rdb, p, 1, 10*time.Second, 10*time.Second)
	fail(t, b, "a")
	m, err := b.Open(context.Background(), []string{"a", "b"})
	if err != nil || !m["a"] || m["b"] {
		t.Fatalf("got %v %v", m, err)
	}
	if m, err := b.Open(context.Background(), nil); err != nil || len(m) != 0 {
		t.Fatalf("empty: %v %v", m, err)
	}
}

func TestSuccessResetsCount(t *testing.T) {
	rdb, p := redistest.New(t)
	b := New(rdb, p, 3, time.Second, 10*time.Second)
	fail(t, b, "x")
	fail(t, b, "x")
	if err := b.Success(context.Background(), "x"); err != nil {
		t.Fatal(err)
	}
	if fail(t, b, "x") || fail(t, b, "x") {
		t.Fatal("success should reset the count")
	}
	if !fail(t, b, "x") {
		t.Fatal("3 fresh failures should open")
	}
}

func TestWindowExpiresOldFailures(t *testing.T) {
	rdb, p := redistest.New(t)
	b := New(rdb, p, 3, time.Second, 100*time.Millisecond)
	fail(t, b, "x")
	fail(t, b, "x")
	ctx := context.Background()
	redistest.Eventually(t, func() bool {
		n, err := rdb.Exists(ctx, b.failKey("x")).Result()
		return err == nil && n == 0
	}, 2*time.Second)
	if fail(t, b, "x") {
		t.Fatal("stale failures must not count")
	}
	if isOpen(t, b, "x") {
		t.Fatal("should not be open")
	}
}
