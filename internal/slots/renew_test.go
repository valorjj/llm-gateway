package slots

import (
	"context"
	"testing"
	"time"

	"github.com/valorjj/llm-gateway/internal/redistest"
)

func TestRenewKeepsSlotUntilStopped(t *testing.T) {
	rdb, p := redistest.New(t)
	s := New(rdb, p, 300*time.Millisecond)
	ctx := context.Background()
	c := []Candidate{{"a", 1, 1}}
	_, tok, ok := acquire(t, s, c)
	if !ok {
		t.Fatal("first acquire")
	}
	// renew for ~3 leases: the slot must stay taken the whole time.
	for i := 0; i < 12; i++ {
		time.Sleep(80 * time.Millisecond) // real Redis time is the subject here
		if ok, err := s.Renew(ctx, "a", tok); err != nil || !ok {
			t.Fatalf("renew %d: ok=%v err=%v", i, ok, err)
		}
		if _, _, got := acquire(t, s, c); got {
			t.Fatalf("slot stolen while renewing (iteration %d)", i)
		}
	}
	redistest.Eventually(t, func() bool {
		_, _, got := acquire(t, s, c)
		return got
	}, 3*time.Second)
}

func TestRenewAfterReleaseOrExpiryIsFalse(t *testing.T) {
	rdb, p := redistest.New(t)
	s := New(rdb, p, 150*time.Millisecond)
	ctx := context.Background()
	c := []Candidate{{"a", 1, 2}}
	_, tok, _ := acquire(t, s, c)
	if err := s.Release(ctx, "a", tok); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.Renew(ctx, "a", tok); err != nil || ok {
		t.Fatalf("after release: ok=%v err=%v", ok, err)
	}
	_, tok2, _ := acquire(t, s, c)
	// wait (without renewing) until the lease has run out in Redis time; the
	// member itself stays in the set until the next Acquire purges it.
	redistest.Eventually(t, func() bool {
		score, err := rdb.ZScore(ctx, s.key("a"), tok2).Result()
		now, terr := rdb.Time(ctx).Result()
		return err == nil && terr == nil && int64(score) <= now.UnixMilli()
	}, 3*time.Second)
	if ok, err := s.Renew(ctx, "a", tok2); err != nil || ok {
		t.Fatalf("expired slot renewed: ok=%v err=%v", ok, err)
	}
}
