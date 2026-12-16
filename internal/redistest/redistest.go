// Package redistest is a test helper: it connects to the Redis named by
// TEST_REDIS_ADDR (skipping the test when unset) and isolates each test with a
// key prefix.
package redistest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// New returns a client and a unique key prefix for this test. The test is
// skipped if TEST_REDIS_ADDR is not set. On cleanup every key under the prefix
// is deleted and the client is closed.
func New(t *testing.T) (*redis.Client, string) {
	t.Helper()
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("TEST_REDIS_ADDR not set; skipping Redis integration test")
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		rdb.Close() //nolint:errcheck // already failing the test
		t.Fatalf("redis ping %s: %v", addr, err)
	}
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	prefix := "test:" + t.Name() + ":" + hex.EncodeToString(b[:]) + ":"
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		iter := rdb.Scan(ctx, 0, prefix+"*", 100).Iterator()
		for iter.Next(ctx) {
			rdb.Del(ctx, iter.Val()) //nolint:errcheck // best-effort cleanup
		}
		rdb.Close() //nolint:errcheck // test teardown
	})
	return rdb, prefix
}

// Eventually polls cond every 10ms until it returns true, failing the test if
// timeout passes first. Use it for Redis-side time (PX expiry, XAUTOCLAIM idle).
func Eventually(t *testing.T, cond func() bool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("condition not met within %v", timeout)
		}
		time.Sleep(10 * time.Millisecond) // polling interval, not an assumed wait
	}
}
