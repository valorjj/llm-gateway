package queue

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/valorjj/llm-gateway/internal/redistest"
)

func setup(t *testing.T) (*Queue, redis.Cmdable) {
	t.Helper()
	rdb, prefix := redistest.New(t)
	q := New(rdb, prefix)
	if err := q.EnsureGroup(context.Background()); err != nil {
		t.Fatal(err)
	}
	return q, rdb
}

func job(id string) Job {
	return Job{ID: id, ReplyTo: "pod-a", DeadlineMS: 111, EnqueuedMS: 222, Body: []byte(`{"x":"` + id + `"}`)}
}

func enqueue(t *testing.T, q *Queue, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if err := q.Enqueue(context.Background(), job(id)); err != nil {
			t.Fatal(err)
		}
	}
}

func mustLag(t *testing.T, q *Queue, want int64) {
	t.Helper()
	got, err := q.Lag(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("lag = %d, want %d", got, want)
	}
}

func mustRead(t *testing.T, q *Queue, consumer string) *Delivery {
	t.Helper()
	d, err := q.Read(context.Background(), consumer, time.Second)
	if err != nil || d == nil {
		t.Fatalf("read: d=%v err=%v", d, err)
	}
	return d
}

func TestEnqueueReadDone(t *testing.T) {
	ctx := context.Background()
	q, rdb := setup(t)
	enqueue(t, q, "a", "b", "c")
	mustLag(t, q, 3)
	d := mustRead(t, q, "c1")
	if d.Job.ID != "a" || d.Job.ReplyTo != "pod-a" || d.Job.DeadlineMS != 111 || d.Job.EnqueuedMS != 222 || string(d.Job.Body) != `{"x":"a"}` || d.Deliveries != 1 {
		t.Fatalf("unexpected delivery %+v", d)
	}
	mustLag(t, q, 2)
	if err := q.Done(ctx, d); err != nil {
		t.Fatal(err)
	}
	if n := rdb.XLen(ctx, q.stream).Val(); n != 2 {
		t.Fatalf("xlen = %d, want 2", n)
	}
}

func TestReadTimeoutReturnsNil(t *testing.T) {
	q, _ := setup(t)
	d, err := q.Read(context.Background(), "c1", 50*time.Millisecond)
	if err != nil || d != nil {
		t.Fatalf("d=%v err=%v", d, err)
	}
}

func TestLagSurvivesXDel(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	enqueue(t, q, "a", "b", "c")
	var ds []*Delivery
	for i := 0; i < 3; i++ {
		ds = append(ds, mustRead(t, q, "c1"))
	}
	if err := q.Done(ctx, ds[1]); err != nil {
		t.Fatal(err)
	}
	mustLag(t, q, 0)
	enqueue(t, q, "d")
	mustLag(t, q, 1)
}

// Trimming unread entries makes Redis unable to compute lag (go-redis reports
// -1); Lag must then fall back to XLEN. The raw value is logged so the actual
// Redis behaviour is visible.
func TestLagFallbackAfterTrim(t *testing.T) {
	ctx := context.Background()
	q, rdb := setup(t)
	enqueue(t, q, "a", "b", "c", "d")
	mustRead(t, q, "c1")
	if err := rdb.XTrimMaxLen(ctx, q.stream, 2).Err(); err != nil {
		t.Fatal(err)
	}
	groups, err := rdb.XInfoGroups(ctx, q.stream).Result()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("raw group lag after trim = %d (-1 means nil)", groups[0].Lag)
	got, err := q.Lag(ctx)
	if err != nil {
		t.Fatal(err)
	}
	xlen := rdb.XLen(ctx, q.stream).Val()
	if groups[0].Lag < 0 {
		if got != xlen {
			t.Fatalf("lag = %d, want XLEN %d", got, xlen)
		}
	} else if got != groups[0].Lag {
		t.Fatalf("lag = %d, want %d", got, groups[0].Lag)
	}
}

func TestXLenFallbackFunction(t *testing.T) {
	q, _ := setup(t)
	enqueue(t, q, "a", "b")
	n, err := q.xlenFallback(context.Background())
	if err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
}

func TestEnsureGroupTwice(t *testing.T) {
	q, _ := setup(t)
	if err := q.EnsureGroup(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestReadRecoversFromNoGroup(t *testing.T) {
	ctx := context.Background()
	q, rdb := setup(t)
	enqueue(t, q, "a")
	if err := rdb.XGroupDestroy(ctx, q.stream, groupName).Err(); err != nil {
		t.Fatal(err)
	}
	if d := mustRead(t, q, "c1"); d.Job.ID != "a" { // group recreated at 0
		t.Fatalf("got %s", d.Job.ID)
	}
}

func TestReclaimRecoversFromNoGroup(t *testing.T) {
	ctx := context.Background()
	q, rdb := setup(t)
	if err := rdb.XGroupDestroy(ctx, q.stream, groupName).Err(); err != nil {
		t.Fatal(err)
	}
	d, err := q.Reclaim(ctx, "r1", 10*time.Millisecond)
	if err != nil || d != nil {
		t.Fatalf("d=%v err=%v", d, err)
	}
	if g := rdb.XInfoGroups(ctx, q.stream).Val(); len(g) != 1 {
		t.Fatalf("group not recreated: %v", g)
	}
}

func TestEnqueueBeforeGroup(t *testing.T) {
	ctx := context.Background()
	rdb, prefix := redistest.New(t)
	q := New(rdb, prefix)
	enqueue(t, q, "early")
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatal(err)
	}
	if d := mustRead(t, q, "c1"); d.Job.ID != "early" {
		t.Fatalf("got %s", d.Job.ID)
	}
}

func TestReclaimIdle(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	enqueue(t, q, "a")
	mustRead(t, q, "A")
	var got *Delivery
	redistest.Eventually(t, func() bool {
		d, err := q.Reclaim(ctx, "B", 100*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		got = d
		return d != nil
	}, 3*time.Second)
	if got.Job.ID != "a" || got.Deliveries != 2 {
		t.Fatalf("got %+v", got)
	}
}

func owner(t *testing.T, rdb redis.Cmdable, q *Queue, id string) string {
	t.Helper()
	ext, err := rdb.XPendingExt(context.Background(), &redis.XPendingExtArgs{
		Stream: q.stream, Group: groupName, Start: id, End: id, Count: 1,
	}).Result()
	if err != nil || len(ext) != 1 {
		t.Fatalf("xpending: %v %v", ext, err)
	}
	return ext[0].Consumer
}

func TestHeartbeatOwnership(t *testing.T) {
	ctx := context.Background()
	q, rdb := setup(t)
	enqueue(t, q, "a")
	d := mustRead(t, q, "A")

	// A heartbeats every 50ms for 1s; B's reclaim (minIdle 200ms) must stay nil.
	stop := time.After(time.Second)
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
loop:
	for {
		select {
		case <-stop:
			break loop
		case <-tick.C:
			owned, err := q.Heartbeat(ctx, "A", d)
			if err != nil || !owned {
				t.Fatalf("owned=%v err=%v", owned, err)
			}
			got, err := q.Reclaim(ctx, "B", 200*time.Millisecond)
			if err != nil || got != nil {
				t.Fatalf("reclaim took a live job: %v %v", got, err)
			}
		}
	}

	// A stops heartbeating: B takes over.
	redistest.Eventually(t, func() bool {
		got, err := q.Reclaim(ctx, "B", 200*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		return got != nil
	}, 3*time.Second)

	owned, err := q.Heartbeat(ctx, "A", d)
	if err != nil || owned {
		t.Fatalf("A should have lost ownership: owned=%v err=%v", owned, err)
	}
	if o := owner(t, rdb, q, d.StreamID); o != "B" {
		t.Fatalf("owner = %s, want B", o)
	}
}

func TestHeartbeatAfterDone(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	enqueue(t, q, "a")
	d := mustRead(t, q, "A")
	if err := q.Done(ctx, d); err != nil {
		t.Fatal(err)
	}
	owned, err := q.Heartbeat(ctx, "A", d)
	if err != nil || owned {
		t.Fatalf("owned=%v err=%v", owned, err)
	}
}

func TestReclaimClearsDeletedEntry(t *testing.T) {
	ctx := context.Background()
	q, rdb := setup(t)
	enqueue(t, q, "a")
	d := mustRead(t, q, "A")
	if err := rdb.XDel(ctx, q.stream, d.StreamID).Err(); err != nil { // in PEL, gone from stream
		t.Fatal(err)
	}
	redistest.Eventually(t, func() bool {
		got, err := q.Reclaim(ctx, "B", 50*time.Millisecond)
		if err != nil || got != nil {
			t.Fatalf("got=%v err=%v", got, err)
		}
		return rdb.XPending(ctx, q.stream, groupName).Val().Count == 0
	}, 3*time.Second)
}

func TestDeleteConsumer(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	enqueue(t, q, "a")
	d := mustRead(t, q, "A")
	ok, err := q.DeleteConsumer(ctx, "A")
	if err != nil || ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if err := q.Done(ctx, d); err != nil {
		t.Fatal(err)
	}
	ok, err = q.DeleteConsumer(ctx, "A")
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
}

func TestBadEntryIsDropped(t *testing.T) {
	rdb, prefix := redistest.New(t)
	ctx := context.Background()
	q := New(rdb, prefix)
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatal(err)
	}
	if err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: prefix + "jobs", Values: map[string]any{"id": "x", "deadline_ms": "nope"}}).Err(); err != nil {
		t.Fatal(err)
	}
	d, err := q.Read(ctx, "a", 100*time.Millisecond)
	if d != nil || !errors.Is(err, ErrBadEntry) {
		t.Fatalf("got %v, %v; want nil, ErrBadEntry", d, err)
	}
	if n := rdb.XLen(ctx, prefix+"jobs").Val(); n != 0 {
		t.Fatalf("stream len %d, want 0", n)
	}
	p, err := rdb.XPending(ctx, prefix+"jobs", "workers").Result()
	if err != nil || p.Count != 0 {
		t.Fatalf("pending %v %v, want 0", p, err)
	}
}

func TestGroupStats(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	enqueue(t, q, "a", "b", "c")
	d := mustRead(t, q, "A")
	check := func(wantLag, wantPend int64) {
		t.Helper()
		lag, pend, err := q.GroupStats(ctx)
		if err != nil || lag != wantLag || pend != wantPend {
			t.Fatalf("stats = (%d, %d, %v), want (%d, %d)", lag, pend, err, wantLag, wantPend)
		}
	}
	check(2, 1)
	if err := q.Done(ctx, d); err != nil {
		t.Fatal(err)
	}
	check(2, 0)
}

func TestIdleConsumers(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	enqueue(t, q, "a", "b")
	mustRead(t, q, "A") // stays pending
	db := mustRead(t, q, "B")
	if err := q.Done(ctx, db); err != nil {
		t.Fatal(err)
	}
	// C keeps touching the group (an empty BLOCK read counts) so it is never idle.
	redistest.Eventually(t, func() bool {
		if _, err := q.Read(ctx, "C", 5*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		got, err := q.IdleConsumers(ctx, 300*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		return len(got) == 1 && got[0] == "B"
	}, 5*time.Second)
}

// R2 #10: deleting a consumer that is blocked in XREADGROUP BLOCK. The result
// is logged; the assertion is that the next job is delivered exactly once.
func TestDeleteConsumerWhileBlocked(t *testing.T) {
	ctx := context.Background()
	q, rdb := setup(t)
	type res struct {
		d   *Delivery
		err error
	}
	xc := make(chan res, 1)
	go func() {
		d, err := q.Read(ctx, "X", 3*time.Second)
		xc <- res{d, err}
	}()
	has := func() bool {
		cs, _ := rdb.XInfoConsumers(ctx, q.stream, groupName).Result()
		for _, c := range cs {
			if c.Name == "X" {
				return true
			}
		}
		return false
	}
	redistest.Eventually(t, has, 5*time.Second)
	ok, err := q.DeleteConsumer(ctx, "X")
	if err != nil || !ok {
		t.Fatalf("delete: ok=%v err=%v", ok, err)
	}
	enqueue(t, q, "after-delete")
	r := <-xc
	if r.err != nil {
		t.Fatalf("blocked read failed: %v", r.err)
	}
	var d *Delivery
	if r.d != nil {
		t.Logf("X's blocked read still received the job (consumer recreated: %v)", has())
		d = r.d
	} else {
		t.Log("X's blocked read returned nothing; the job is left for the next read")
		d = mustRead(t, q, "Y")
	}
	if d.Job.ID != "after-delete" {
		t.Fatalf("job = %q", d.Job.ID)
	}
	// exactly once: nobody else can get it, and it is pending for one consumer.
	if again, err := q.Read(ctx, "Z", 100*time.Millisecond); err != nil || again != nil {
		t.Fatalf("second delivery: %v %v", again, err)
	}
	lag, pend, _ := q.GroupStats(ctx)
	if lag != 0 || pend != 1 {
		t.Fatalf("stats lag=%d pending=%d, want 0 and 1", lag, pend)
	}
	if err := q.Done(ctx, d); err != nil {
		t.Fatal(err)
	}
}
