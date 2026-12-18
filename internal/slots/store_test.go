package slots

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/valorjj/llm-gateway/internal/redistest"
)

func TestStoreLoad(t *testing.T) {
	rdb, prefix := redistest.New(t)
	ctx := context.Background()
	s := New(rdb, prefix, time.Minute)

	// Two live leases and one expired lease on the backend.
	cands := []Candidate{{Name: "a", Tier: 1, Limit: 8}}
	for range 2 {
		if _, _, ok, err := s.Acquire(ctx, cands); err != nil || !ok {
			t.Fatalf("acquire: ok=%v err=%v", ok, err)
		}
	}
	if err := rdb.ZAdd(ctx, SlotKey(prefix, "a"), redis.Z{Score: 1, Member: "stale"}).Err(); err != nil {
		t.Fatal(err)
	}

	used, err := StoreLoad(ctx, rdb, prefix, "a", 7, 0.25, 1500*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if used != 2 {
		t.Fatalf("used = %d, want 2 (expired lease must not count)", used)
	}
	h, err := rdb.HGetAll(ctx, LoadKey(prefix, "a")).Result()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{LoadFieldWaiting: "7", LoadFieldKV: "0.25", LoadFieldUsed: "2", LoadFieldMaxAge: "1500"}
	for k, v := range want {
		if h[k] != v {
			t.Errorf("%s = %q, want %q", k, h[k], v)
		}
	}
	if len(h) != 5 {
		t.Errorf("fields = %v, want exactly five", h)
	}
	at, err := strconv.ParseInt(h[LoadFieldAt], 10, 64)
	if err != nil {
		t.Fatalf("at = %q: %v", h[LoadFieldAt], err)
	}
	if d := time.Since(time.UnixMilli(at)); d < -time.Second || d > 5*time.Second {
		t.Errorf("at off from wall clock by %v", d)
	}
	ttl, err := rdb.PTTL(ctx, LoadKey(prefix, "a")).Result()
	if err != nil {
		t.Fatal(err)
	}
	if ttl <= 0 || ttl > 1500*time.Millisecond {
		t.Errorf("TTL = %v, want in (0, 1.5s]", ttl)
	}
}

func TestStoreLoadRejectsInvalid(t *testing.T) {
	rdb, prefix := redistest.New(t)
	ctx := context.Background()
	nan := func() float64 { z := 0.0; return z / z }()
	tests := []struct {
		name    string
		waiting int64
		kv      float64
		maxAge  time.Duration
	}{
		{"negative waiting", -1, 0.5, time.Second},
		{"nan kv", 0, nan, time.Second},
		{"kv above 1", 0, 1.5, time.Second},
		{"kv below 0", 0, -0.1, time.Second},
		{"zero max age", 0, 0.5, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := StoreLoad(ctx, rdb, prefix, "a", tc.waiting, tc.kv, tc.maxAge); err == nil {
				t.Fatal("want error")
			}
			if n, _ := rdb.Exists(ctx, LoadKey(prefix, "a")).Result(); n != 0 {
				t.Fatal("key written despite error")
			}
		})
	}
}
