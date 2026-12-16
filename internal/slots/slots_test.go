package slots

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valorjj/llm-gateway/internal/redistest"
)

func acquire(t *testing.T, s *Slots, c []Candidate) (string, string, bool) {
	t.Helper()
	name, tok, ok, err := s.Acquire(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	return name, tok, ok
}

func TestTierOrderAndRelease(t *testing.T) {
	rdb, p := redistest.New(t)
	s := New(rdb, p, 10*time.Second)
	c := []Candidate{{"a", 1, 1}, {"b", 2, 2}}
	var toks []string
	for i, want := range []string{"a", "b", "b"} {
		n, tok, ok := acquire(t, s, c)
		if !ok || n != want {
			t.Fatalf("acquire %d: got %q ok=%v, want %q", i+1, n, ok, want)
		}
		toks = append(toks, tok)
	}
	if _, _, ok := acquire(t, s, c); ok {
		t.Fatal("4th acquire should fail")
	}
	if err := s.Release(context.Background(), "a", toks[0]); err != nil {
		t.Fatal(err)
	}
	if n, _, ok := acquire(t, s, c); !ok || n != "a" {
		t.Fatalf("after release got %q ok=%v, want a", n, ok)
	}
}

func TestMostFreeWithinTierAndTieOrder(t *testing.T) {
	rdb, p := redistest.New(t)
	s := New(rdb, p, 10*time.Second)
	if n, _, _ := acquire(t, s, []Candidate{{"b", 1, 3}}); n != "b" {
		t.Fatal("setup")
	}
	if n, _, ok := acquire(t, s, []Candidate{{"b", 1, 3}, {"c", 1, 3}}); !ok || n != "c" {
		t.Fatalf("got %q, want c (more free)", n)
	}
	// b and c now both have 1 used: tie -> argument order.
	if n, _, _ := acquire(t, s, []Candidate{{"c", 1, 3}, {"b", 1, 3}}); n != "c" {
		t.Fatalf("tie got %q, want c (first argument)", n)
	}
}

func TestHasCapacityReservesNothing(t *testing.T) {
	rdb, p := redistest.New(t)
	ctx := context.Background()
	s := New(rdb, p, 10*time.Second)
	c := []Candidate{{"a", 1, 1}, {"b", 1, 1}}
	has := func() bool {
		ok, err := s.HasCapacity(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	for i := 0; i < 3; i++ {
		if !has() {
			t.Fatal("empty should have capacity")
		}
	}
	if n := rdb.ZCard(ctx, s.key("a")).Val() + rdb.ZCard(ctx, s.key("b")).Val(); n != 0 {
		t.Fatalf("HasCapacity changed slot count: %d", n)
	}
	acquire(t, s, c)
	if !has() {
		t.Fatal("one still free")
	}
	acquire(t, s, c)
	if has() {
		t.Fatal("all full")
	}
	if ok, err := s.HasCapacity(ctx, nil); ok || err != nil {
		t.Fatalf("empty cands: %v %v", ok, err)
	}
}

func TestLeaseExpiry(t *testing.T) {
	rdb, p := redistest.New(t)
	s := New(rdb, p, 100*time.Millisecond)
	c := []Candidate{{"a", 1, 1}}
	acquire(t, s, c)
	if _, _, ok := acquire(t, s, c); ok {
		t.Fatal("should be full right after acquire")
	}
	redistest.Eventually(t, func() bool {
		ok, err := s.HasCapacity(context.Background(), c)
		return err == nil && ok
	}, 2*time.Second)
	if _, _, ok := acquire(t, s, c); !ok {
		t.Fatal("expired lease should free the slot")
	}
}

func TestEmptyCandidates(t *testing.T) {
	rdb, p := redistest.New(t)
	s := New(rdb, p, time.Second)
	n, tok, ok, err := s.Acquire(context.Background(), nil)
	if ok || err != nil || n != "" || tok != "" {
		t.Fatalf("got %q %q %v %v", n, tok, ok, err)
	}
}

func TestConcurrentAcquireRespectsLimit(t *testing.T) {
	rdb, p := redistest.New(t)
	s := New(rdb, p, 10*time.Second)
	c := []Candidate{{"a", 1, 5}}
	var okCount atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, _, ok, err := s.Acquire(context.Background(), c)
			if err != nil {
				t.Error(err)
				return
			}
			if ok {
				okCount.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := okCount.Load(); got != 5 {
		t.Fatalf("ok=%d, want exactly 5", got)
	}
	if n := rdb.ZCard(context.Background(), s.key("a")).Val(); n != 5 {
		t.Fatalf("ZCARD=%d, want 5", n)
	}
}
