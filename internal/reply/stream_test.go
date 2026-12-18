package reply

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/valorjj/llm-gateway/internal/redistest"
)

func pushChunk(t *testing.T, d *Dispatcher, prefix string, r Reply) {
	t.Helper()
	if err := PushChunk(context.Background(), d.rdb, prefix, "pod1", r, time.Minute); err != nil {
		t.Fatal(err)
	}
}

func TestStreamOrderAndPushOrder(t *testing.T) {
	d, _, prefix, _, _ := start(t)
	ch, cancel := d.RegisterStream("s", 16)
	defer cancel()
	for i := 0; i < 5; i++ {
		pushChunk(t, d, prefix, Reply{ID: "s", Kind: KindChunk, Seq: int64(i), Epoch: 1, Chunk: fmt.Sprint(i)})
	}
	pushChunk(t, d, prefix, Reply{ID: "s", Kind: KindEnd, Seq: 5, Epoch: 1})
	for i := 0; i < 5; i++ {
		if r := recv(t, ch); r.Kind != KindChunk || r.Seq != int64(i) {
			t.Fatalf("message %d: %+v", i, r)
		}
	}
	if r := recv(t, ch); r.Kind != KindEnd {
		t.Fatalf("want end, got %+v", r)
	}
	// terminal message removed the waiter: the next message is an orphan.
	pushChunk(t, d, prefix, Reply{ID: "s", Kind: KindChunk, Seq: 6, Epoch: 1})
	redistest.Eventually(t, func() bool { return testutil.ToFloat64(d.orphanChunks) == 1 }, 5*time.Second)
	if got := testutil.ToFloat64(d.pops); got != 7 {
		t.Fatalf("pops = %v, want 7", got)
	}
}

func TestPushIsFIFO(t *testing.T) {
	d, _, prefix, _, _ := start(t)
	c1, x1 := d.Register("1")
	defer x1()
	c2, x2 := d.Register("2")
	defer x2()
	push(t, d, prefix, Reply{ID: "1", Status: 200})
	push(t, d, prefix, Reply{ID: "2", Status: 201})
	// both arrive; list order is checked directly on a quiet list below.
	recv(t, c1)
	recv(t, c2)

	rdb, p2 := redistest.New(t)
	for i := 1; i <= 3; i++ {
		if err := Push(context.Background(), rdb, p2, "q", Reply{ID: fmt.Sprint(i)}, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	vals, err := rdb.LRange(context.Background(), p2+"replies:q", 0, -1).Result()
	if err != nil || len(vals) != 3 {
		t.Fatalf("lrange: %v %v", vals, err)
	}
	for i, v := range vals {
		var r Reply
		if err := jsonUnmarshal(v, &r); err != nil || r.ID != fmt.Sprint(i+1) {
			t.Fatalf("pos %d: %q (%v)", i, v, err)
		}
	}
}

func TestStreamMarker(t *testing.T) {
	rdb, prefix := redistest.New(t)
	ctx := context.Background()
	if err := PushChunk(ctx, rdb, prefix, "p", Reply{ID: "a", Kind: KindChunk, Seq: 1, Epoch: 1}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if ok, err := StreamStarted(ctx, rdb, prefix, "a"); err != nil || ok {
		t.Fatalf("Seq 1 only: started=%v err=%v", ok, err)
	}
	if err := PushChunk(ctx, rdb, prefix, "p", Reply{ID: "a", Kind: KindChunk, Seq: 0, Epoch: 1}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if ok, err := StreamStarted(ctx, rdb, prefix, "a"); err != nil || !ok {
		t.Fatalf("Seq 0: started=%v err=%v", ok, err)
	}
	if ttl := rdb.TTL(ctx, prefix+"stream:a").Val(); ttl <= 0 {
		t.Fatalf("marker TTL = %v", ttl)
	}
	if v := rdb.Get(ctx, prefix+"stream:a").Val(); v != "1" {
		t.Fatalf("marker value = %q, want epoch 1", v)
	}
}

func TestCancelKey(t *testing.T) {
	rdb, prefix := redistest.New(t)
	ctx := context.Background()
	if ok, err := Cancelled(ctx, rdb, prefix, "x"); err != nil || ok {
		t.Fatalf("before: %v %v", ok, err)
	}
	if err := SetCancel(ctx, rdb, prefix, "x", time.Minute); err != nil {
		t.Fatal(err)
	}
	if ok, err := Cancelled(ctx, rdb, prefix, "x"); err != nil || !ok {
		t.Fatalf("after: %v %v", ok, err)
	}
	if ttl := rdb.TTL(ctx, prefix+"cancel:x").Val(); ttl <= 0 {
		t.Fatalf("cancel TTL = %v", ttl)
	}
}

func TestStreamOverflowDoesNotBlockOthers(t *testing.T) {
	d, _, prefix, _, _ := start(t)
	sch, cancelS := d.RegisterStream("s", 2)
	defer cancelS()
	fch, cancelF := d.Register("full")
	defer cancelF()
	for i := 0; i < 5; i++ {
		pushChunk(t, d, prefix, Reply{ID: "s", Kind: KindChunk, Seq: int64(i), Epoch: 1})
	}
	push(t, d, prefix, Reply{ID: "full", Status: 200, Body: []byte("ok")})
	if r := recv(t, fch); r.Status != 200 {
		t.Fatalf("other waiter got %+v", r)
	}
	// stream channel: buffered messages, then closed with no terminal message.
	got := 0
	deadline := time.After(5 * time.Second)
loop:
	for {
		select {
		case _, ok := <-sch:
			if !ok {
				break loop
			}
			got++
		case <-deadline:
			t.Fatal("channel not closed")
		}
	}
	if got != 2 {
		t.Fatalf("buffered messages = %d, want 2", got)
	}
	if v := testutil.ToFloat64(d.overflow); v != 1 {
		t.Fatalf("overflow = %v, want 1", v)
	}
	// the remaining chunks (Seq 3, 4) found no waiter: orphan chunks.
	redistest.Eventually(t, func() bool { return testutil.ToFloat64(d.orphanChunks) == 2 }, 5*time.Second)
}

func TestStreamWaiterGetsFullReply(t *testing.T) {
	d, _, prefix, _, _ := start(t)
	ch, cancel := d.RegisterStream("s", 4)
	defer cancel()
	push(t, d, prefix, Reply{ID: "s", Status: 429, Body: []byte(`{"error":1}`)})
	if r := recv(t, ch); r.Kind != KindFull || r.Status != 429 {
		t.Fatalf("got %+v", r)
	}
	push(t, d, prefix, Reply{ID: "s", Status: 429})
	redistest.Eventually(t, func() bool { return testutil.ToFloat64(d.orphan) == 1 }, 5*time.Second)
}

func TestStreamState(t *testing.T) {
	chunk := func(epoch, seq int64) Reply { return Reply{Kind: KindChunk, Epoch: epoch, Seq: seq} }
	abort := func(epoch, seq int64) Reply { return Reply{Kind: KindAbort, Epoch: epoch, Seq: seq} }
	end := func(epoch, seq int64) Reply { return Reply{Kind: KindEnd, Epoch: epoch, Seq: seq} }
	tests := []struct {
		name string
		in   []Reply
		want []Action
	}{
		{"in order", []Reply{chunk(1, 0), chunk(1, 1), chunk(1, 2), end(1, 3)}, []Action{Deliver, Deliver, Deliver, Deliver}},
		{"duplicate", []Reply{chunk(1, 0), chunk(1, 1), chunk(1, 1), chunk(1, 2)}, []Action{Deliver, Deliver, Drop, Deliver}},
		{"gap", []Reply{chunk(1, 0), chunk(1, 2)}, []Action{Deliver, Abort}},
		{"missing start", []Reply{chunk(1, 1)}, []Action{Abort}},
		{"lower epoch", []Reply{chunk(2, 0), chunk(1, 1), chunk(2, 1)}, []Action{Deliver, Drop, Deliver}},
		{"higher epoch chunk", []Reply{chunk(1, 0), chunk(2, 0), chunk(1, 1)}, []Action{Deliver, Drop, Deliver}},
		{"higher epoch abort", []Reply{chunk(1, 0), abort(2, 0)}, []Action{Deliver, Abort}},
		{"same epoch abort", []Reply{chunk(1, 0), abort(1, 1)}, []Action{Deliver, Abort}},
		{"abort first", []Reply{abort(1, 0)}, []Action{Abort}},
		{"full reply first", []Reply{{Kind: KindFull, Status: 200}}, []Action{Deliver}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var s StreamState
			for i, r := range tc.in {
				if got := s.Accept(r); got != tc.want[i] {
					t.Fatalf("message %d (%+v): got %v, want %v", i, r, got, tc.want[i])
				}
			}
		})
	}
}

func jsonUnmarshal(s string, r *Reply) error { return json.Unmarshal([]byte(s), r) }
