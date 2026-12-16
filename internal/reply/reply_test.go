package reply

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/valorjj/llm-gateway/internal/redistest"
)

func recv(t *testing.T, ch <-chan Reply) Reply {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("no reply")
		return Reply{}
	}
}

func start(t *testing.T) (*Dispatcher, context.Context, string, func(), *prometheus.Registry) {
	t.Helper()
	rdb, prefix := redistest.New(t)
	reg := prometheus.NewRegistry()
	d := NewDispatcher(rdb, prefix, "pod1", reg)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { d.Run(ctx); close(done) }() //nolint:errcheck // Run returns nil on cancel
	t.Cleanup(func() { cancel(); <-done })
	return d, ctx, prefix, cancel, reg
}

func push(t *testing.T, d *Dispatcher, prefix string, r Reply) {
	t.Helper()
	if err := Push(context.Background(), d.rdb, prefix, "pod1", r, time.Minute); err != nil {
		t.Fatal(err)
	}
}

func orphans(t *testing.T, reg *prometheus.Registry, d *Dispatcher) float64 {
	t.Helper()
	return testutil.ToFloat64(d.orphan)
}

func TestRoutesByID(t *testing.T) {
	d, _, prefix, _, _ := start(t)
	c1, cancel1 := d.Register("1")
	defer cancel1()
	c2, cancel2 := d.Register("2")
	defer cancel2()
	push(t, d, prefix, Reply{ID: "2", Status: 200, Body: []byte("two"), Backend: "b", Attempts: 1})
	push(t, d, prefix, Reply{ID: "1", Status: 502, Body: []byte("one")})
	r1, r2 := recv(t, c1), recv(t, c2)
	if r1.ID != "1" || r1.Status != 502 || string(r1.Body) != "one" {
		t.Fatalf("r1=%+v", r1)
	}
	if r2.ID != "2" || r2.Backend != "b" || r2.Attempts != 1 || string(r2.Body) != "two" {
		t.Fatalf("r2=%+v", r2)
	}
}

func TestOrphans(t *testing.T) {
	d, _, prefix, _, reg := start(t)
	push(t, d, prefix, Reply{ID: "nobody"})
	redistest.Eventually(t, func() bool { return orphans(t, reg, d) == 1 }, 5*time.Second)

	ch, cancel := d.Register("dup")
	defer cancel()
	push(t, d, prefix, Reply{ID: "dup", Status: 1})
	push(t, d, prefix, Reply{ID: "dup", Status: 2})
	first := recv(t, ch)
	redistest.Eventually(t, func() bool { return orphans(t, reg, d) == 2 }, 5*time.Second)
	if first.Status != 1 && first.Status != 2 {
		t.Fatalf("unexpected %+v", first)
	}
	select {
	case r := <-ch:
		t.Fatalf("second reply delivered: %+v", r)
	default:
	}

	_, cancel2 := d.Register("gone")
	cancel2()
	push(t, d, prefix, Reply{ID: "gone"})
	redistest.Eventually(t, func() bool { return orphans(t, reg, d) == 3 }, 5*time.Second)
}

func TestTTLAndReady(t *testing.T) {
	rdb, prefix := redistest.New(t)
	d := NewDispatcher(rdb, prefix, "pod1", nil)
	if d.Ready() {
		t.Fatal("ready before Run")
	}
	if err := Push(context.Background(), rdb, prefix, "pod1", Reply{ID: "x"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if ttl := rdb.TTL(context.Background(), listKey(prefix, "pod1")).Val(); ttl <= 0 {
		t.Fatalf("ttl = %v", ttl)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	redistest.Eventually(t, d.Ready, 5*time.Second)
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

func TestConcurrent(t *testing.T) {
	d, _, prefix, _, _ := start(t)
	const n = 100
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprint(i)
			ch, cancel := d.Register(id)
			defer cancel()
			if err := Push(context.Background(), d.rdb, prefix, "pod1", Reply{ID: id, Status: i}, time.Minute); err != nil {
				t.Error(err)
				return
			}
			select {
			case r := <-ch:
				if r.ID != id || r.Status != i {
					t.Errorf("id %s got %+v", id, r)
				}
			case <-time.After(10 * time.Second):
				t.Errorf("id %s timed out", id)
			}
		}(i)
	}
	wg.Wait()
}
