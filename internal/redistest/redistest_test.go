package redistest

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewPingAndCleanup(t *testing.T) {
	var prefix string
	var addrSet = os.Getenv("TEST_REDIS_ADDR") != ""
	t.Run("inner", func(t *testing.T) {
		rdb, p := New(t) // skips when TEST_REDIS_ADDR is unset
		prefix = p
		ctx := context.Background()
		if err := rdb.Ping(ctx).Err(); err != nil {
			t.Fatal(err)
		}
		if err := rdb.Set(ctx, p+"k", "v", 0).Err(); err != nil {
			t.Fatal(err)
		}
	})
	if !addrSet {
		return
	}
	// Inner test's cleanup has run; the prefix must be empty.
	rdb, _ := New(t)
	keys, err := rdb.Keys(context.Background(), prefix+"*").Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 0 {
		t.Fatalf("leftover keys: %v", keys)
	}
}

func TestEventually(t *testing.T) {
	var n atomic.Int32
	Eventually(t, func() bool { return n.Add(1) >= 3 }, 5*time.Second)
}
