package queue

import (
	"context"
	"testing"
)

// XDEL of an entry the group has not read yet makes Redis unable to compute lag.
func TestLagFallbackAfterXDelUnread(t *testing.T) {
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
	got, err := q.Lag(ctx)
	if err != nil {
		t.Fatal(err)
	}
	xlen := rdb.XLen(ctx, q.stream).Val()
	if raw < 0 && got != xlen {
		t.Fatalf("lag = %d, want XLEN %d", got, xlen)
	}
	if raw >= 0 {
		t.Fatalf("expected Redis to report nil lag, got %d", raw)
	}
}
