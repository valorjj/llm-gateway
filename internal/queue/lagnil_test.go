package queue

import (
	"context"
	"math/rand"
	"testing"
	"time"
)

// XDEL of an entry the group has not read yet makes Redis unable to compute lag.
// The waiting count must not depend on that field.
func TestLagAfterXDelUnread(t *testing.T) {
	ctx := context.Background()
	q, rdb := setup(t)
	enqueue(t, q, "a", "b", "c")
	mustRead(t, q, "c1") // a delivered
	ids := rdb.XRange(ctx, q.stream, "-", "+").Val()
	if err := rdb.XDel(ctx, q.stream, ids[1].ID).Err(); err != nil { // delete unread "b"
		t.Fatal(err)
	}
	raw := rdb.XInfoGroups(ctx, q.stream).Val()[0].Lag
	t.Logf("raw group lag after XDEL of unread entry = %d (-1 means nil)", raw)
	mustLag(t, q, 1) // only "c" is waiting
}

// ADR-029: finished entries are XDELed in whatever order the workers finish.
// That makes Redis's own lag nil for as long as the queue never drains, but
// the waiting count (XLEN - pending) must stay exact. 40 jobs arrive, one
// worker holds 4 at a time and finishes them in random order.
func TestLagExactWhenRedisLagIsNil(t *testing.T) {
	ctx := context.Background()
	q, rdb := setup(t)
	rng := rand.New(rand.NewSource(1))
	const total = 40
	enqueue(t, q, make40(total)...)
	var held []*Delivery
	sawNil := false
	read := func() {
		for len(held) < 4 {
			d, err := q.Read(ctx, "w", 100*time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}
			if d == nil {
				return
			}
			held = append(held, d)
		}
	}
	read()
	delivered, done := len(held), 0
	for done < total-4 { // stop while a backlog is still waiting
		i := rng.Intn(len(held))
		if err := q.Done(ctx, held[i]); err != nil {
			t.Fatal(err)
		}
		held = append(held[:i], held[i+1:]...)
		done++
		read()
		delivered = done + len(held)
		if raw := rdb.XInfoGroups(ctx, q.stream).Val()[0].Lag; raw < 0 {
			sawNil = true
		}
		lag, pend, err := q.GroupStats(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if want := int64(total - delivered); lag != want || pend != int64(len(held)) {
			t.Fatalf("after %d done: lag=%d pending=%d, want lag=%d pending=%d", done, lag, pend, want, len(held))
		}
	}
	if !sawNil {
		t.Log("Redis lag never went nil in this run; the exactness check above still held")
	}
}

func make40(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = "j" + string(rune('A'+i/26)) + string(rune('a'+i%26))
	}
	return ids
}

// pending > XLEN (e.g. the stream was trimmed under a pending entry) -> 0, not negative.
func TestLagNeverNegative(t *testing.T) {
	ctx := context.Background()
	q, rdb := setup(t)
	enqueue(t, q, "a", "b")
	mustRead(t, q, "c1")
	mustRead(t, q, "c2") // pending 2
	ids := rdb.XRange(ctx, q.stream, "-", "+").Val()
	if err := rdb.XDel(ctx, q.stream, ids[0].ID, ids[1].ID).Err(); err != nil { // XLEN 0, pending 2
		t.Fatal(err)
	}
	lag, pend, err := q.GroupStats(ctx)
	if err != nil || lag != 0 || pend != 2 {
		t.Fatalf("stats = (%d, %d, %v), want (0, 2, nil)", lag, pend, err)
	}
}

// No stream and no group yet: nothing waits.
func TestGroupStatsNoStream(t *testing.T) {
	rdbQ, _ := setup(t)
	rdbQ.stream = rdbQ.stream + ":missing"
	lag, pend, err := rdbQ.GroupStats(context.Background())
	if err != nil || lag != 0 || pend != 0 {
		t.Fatalf("stats = (%d, %d, %v), want zeros", lag, pend, err)
	}
}
