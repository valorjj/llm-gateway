package queue

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"
)

func TestStreamAndVersionRoundTrip(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	j := job("s1")
	j.Stream = true
	if err := q.Enqueue(ctx, j); err != nil {
		t.Fatal(err)
	}
	d := mustRead(t, q, "c")
	if !d.Job.Stream || d.Job.Version != JobVersion {
		t.Fatalf("got stream=%v version=%d, want true/%d", d.Job.Stream, d.Job.Version, JobVersion)
	}
	j2 := job("s2")
	if err := q.Enqueue(ctx, j2); err != nil {
		t.Fatal(err)
	}
	if d2 := mustRead(t, q, "c"); d2.Job.Stream || d2.Job.Version != JobVersion {
		t.Fatalf("non-stream job: stream=%v version=%d", d2.Job.Stream, d2.Job.Version)
	}
}

func TestOldEntryWithoutVersionIsV1(t *testing.T) {
	ctx := context.Background()
	q, rdb := setup(t)
	err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: q.stream, Values: map[string]interface{}{
		"id": "old", "reply_to": "pod-a", "deadline_ms": 1, "enqueued_ms": 2, "body": "{}",
	}}).Err()
	if err != nil {
		t.Fatal(err)
	}
	d := mustRead(t, q, "c")
	if d.Job.Version != 1 || d.Job.Stream {
		t.Fatalf("got version=%d stream=%v, want 1/false", d.Job.Version, d.Job.Stream)
	}
}

func TestHigherVersionIsDecodedNotDropped(t *testing.T) {
	ctx := context.Background()
	q, rdb := setup(t)
	err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: q.stream, Values: map[string]interface{}{
		"id": "new", "reply_to": "pod-a", "deadline_ms": 1, "enqueued_ms": 2, "body": "{}", "v": 9, "stream": "1",
	}}).Err()
	if err != nil {
		t.Fatal(err)
	}
	d := mustRead(t, q, "c")
	if d.Job.Version != 9 || !d.Job.Stream {
		t.Fatalf("got version=%d stream=%v, want 9/true", d.Job.Version, d.Job.Stream)
	}
}
