package slots

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/valorjj/llm-gateway/internal/redistest"
)

// snap builds a fresh-looking snapshot hash (at is added by writeLoad).
func snap(waiting int, kv string, used int) map[string]string {
	m := map[string]string{
		LoadFieldWaiting: strconv.Itoa(waiting),
		LoadFieldKV:      kv,
		LoadFieldUsed:    strconv.Itoa(used),
		LoadFieldMaxAge:  "60000",
	}
	return m
}

// writeLoad stores the snapshot with at = Redis TIME - ageMs.
func writeLoad(t *testing.T, rdb *redis.Client, prefix, name string, fields map[string]string, ageMs int64) {
	t.Helper()
	ctx := context.Background()
	tm, err := rdb.Time(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]any{}
	for k, v := range fields {
		m[k] = v
	}
	if _, ok := fields[LoadFieldAt]; !ok {
		m[LoadFieldAt] = strconv.FormatInt(tm.UnixMilli()-ageMs, 10)
	}
	if err := rdb.HSet(ctx, LoadKey(prefix, name), m).Err(); err != nil {
		t.Fatal(err)
	}
}

func fill(t *testing.T, rdb *redis.Client, prefix, name string, n int) {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < n; i++ {
		if err := rdb.ZAdd(ctx, SlotKey(prefix, name), redis.Z{Score: float64(time.Now().Add(time.Hour).UnixMilli()), Member: name + strconv.Itoa(i)}).Err(); err != nil {
			t.Fatal(err)
		}
	}
}

func pick(t *testing.T, s *Slots, c []Candidate) Picked {
	t.Helper()
	p, ok, err := s.Pick(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("pick: no room")
	}
	return p
}

type scoreCase struct {
	name   string
	mode   bool
	w      Weights
	cands  []Candidate
	used   map[string]int // slots already held
	loads  map[string]map[string]string
	ageMs  map[string]int64
	want   string
	scored bool
}

func TestPickScore(t *testing.T) {
	one := Weights{1, 1, 1}
	ab := []Candidate{{"a", 1, 10}, {"b", 1, 10}}
	cases := []scoreCase{
		{name: "no metrics -> slots, scored 0", mode: true, w: one, cands: ab, used: map[string]int{"a": 5}, want: "b"},
		{name: "only one has metrics -> fallback", mode: true, w: one, cands: ab, used: map[string]int{"a": 5},
			loads: map[string]map[string]string{"b": snap(9, "0.9", 0)}, want: "b"},
		{name: "all metrics -> score max", mode: true, w: one, cands: ab,
			// b has more free but huge waiting + kv
			used:  map[string]int{"a": 3, "b": 2},
			loads: map[string]map[string]string{"a": snap(0, "0.1", 3), "b": snap(8, "0.9", 2)},
			want:  "a", scored: true},
		{name: "mode slots ignores metrics", mode: false, w: one, cands: ab,
			used:  map[string]int{"a": 3, "b": 2},
			loads: map[string]map[string]string{"a": snap(0, "0.1", 3), "b": snap(8, "0.9", 2)},
			want:  "b"},
		{name: "full candidate excluded despite best score", mode: true, w: one,
			cands: []Candidate{{"a", 1, 2}, {"b", 1, 10}, {"c", 1, 10}},
			used:  map[string]int{"a": 2, "b": 4, "c": 4},
			loads: map[string]map[string]string{"a": snap(0, "0", 2), "b": snap(5, "0.5", 4), "c": snap(1, "0.5", 4)},
			want:  "c", scored: true},
		{name: "full candidate without metrics is ignored", mode: true, w: one,
			cands: []Candidate{{"a", 1, 2}, {"b", 1, 10}, {"c", 1, 10}},
			used:  map[string]int{"a": 2, "b": 4, "c": 4},
			loads: map[string]map[string]string{"b": snap(5, "0.5", 4), "c": snap(1, "0.5", 4)},
			want:  "c", scored: true},
		{name: "upper tier full -> score in next tier", mode: true, w: one,
			cands: []Candidate{{"a", 1, 1}, {"b", 2, 10}, {"c", 2, 10}},
			used:  map[string]int{"a": 1},
			loads: map[string]map[string]string{"b": snap(6, "0.5", 0), "c": snap(0, "0.5", 0)},
			want:  "c", scored: true},
		{name: "lower tier metrics missing does not matter when tier 1 has room", mode: true, w: one,
			cands: []Candidate{{"a", 1, 10}, {"b", 2, 10}},
			loads: map[string]map[string]string{"a": snap(0, "0", 0)},
			want:  "a", scored: true},
		{name: "single candidate", mode: true, w: one, cands: []Candidate{{"a", 1, 4}},
			loads: map[string]map[string]string{"a": snap(0, "0", 0)}, want: "a", scored: true},
		{name: "all waiting 0 -> free decides", mode: true, w: one, cands: ab,
			used:  map[string]int{"a": 6, "b": 2},
			loads: map[string]map[string]string{"a": snap(0, "0.3", 6), "b": snap(0, "0.3", 2)},
			want:  "b", scored: true},
		{name: "kv missing -> fallback", mode: true, w: one, cands: ab, used: map[string]int{"a": 5},
			loads: map[string]map[string]string{"a": snap(0, "0", 5), "b": {LoadFieldWaiting: "0", LoadFieldUsed: "0", LoadFieldMaxAge: "60000"}},
			want:  "b"},
		{name: "kv nan -> fallback", mode: true, w: one, cands: ab, used: map[string]int{"a": 5},
			loads: map[string]map[string]string{"a": snap(0, "0", 5), "b": snap(0, "nan", 0)}, want: "b"},
		{name: "kv inf -> fallback", mode: true, w: one, cands: ab, used: map[string]int{"a": 5},
			loads: map[string]map[string]string{"a": snap(0, "0", 5), "b": snap(0, "inf", 0)}, want: "b"},
		{name: "waiting -1 -> fallback", mode: true, w: one, cands: ab, used: map[string]int{"a": 5},
			loads: map[string]map[string]string{"a": snap(0, "0", 5), "b": snap(-1, "0", 0)}, want: "b"},
		{name: "kv 1.7 clamped to 1", mode: true, w: Weights{0, 0, 1}, cands: ab,
			used:  map[string]int{"a": 0, "b": 0},
			loads: map[string]map[string]string{"a": snap(0, "1.7", 0), "b": snap(0, "0.5", 0)},
			want:  "b", scored: true},
		{name: "stale at -> fallback", mode: true, w: one, cands: ab, used: map[string]int{"a": 5},
			loads: map[string]map[string]string{"a": snap(0, "0", 5), "b": snap(0, "0", 0)},
			ageMs: map[string]int64{"b": 61000}, want: "b"},
		{name: "non-numeric field -> fallback", mode: true, w: one, cands: ab, used: map[string]int{"a": 5},
			loads: map[string]map[string]string{"a": snap(0, "0", 5), "b": {LoadFieldWaiting: "x", LoadFieldKV: "0", LoadFieldUsed: "0", LoadFieldMaxAge: "60000"}},
			want:  "b"},
		{name: "tie within 1e-9 -> config order", mode: true, w: Weights{0, 0, 1}, cands: ab,
			loads: map[string]map[string]string{"a": snap(0, "0.3", 0), "b": snap(0, "0.30000000000001", 0)},
			want:  "a", scored: true},
		{name: "only waiting weight", mode: true, w: Weights{0, 1, 0}, cands: ab,
			used:  map[string]int{"a": 0, "b": 5},
			loads: map[string]map[string]string{"a": snap(4, "0", 0), "b": snap(0, "0.9", 5)},
			want:  "b", scored: true},
		{name: "only free weight", mode: true, w: Weights{1, 0, 0}, cands: ab,
			used:  map[string]int{"a": 0, "b": 5},
			loads: map[string]map[string]string{"a": snap(4, "0.9", 0), "b": snap(0, "0", 5)},
			want:  "a", scored: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rdb, p := redistest.New(t)
			var opts []Option
			if tc.mode {
				opts = append(opts, WithScore(tc.w))
			}
			s := New(rdb, p, 10*time.Second, opts...)
			for n, u := range tc.used {
				fill(t, rdb, p, n, u)
			}
			for n, m := range tc.loads {
				writeLoad(t, rdb, p, n, m, tc.ageMs[n])
			}
			got := pick(t, s, tc.cands)
			if got.Name != tc.want || got.Scored != tc.scored {
				t.Fatalf("got %s scored=%v, want %s scored=%v", got.Name, got.Scored, tc.want, tc.scored)
			}
		})
	}
}

// R4 finding 1, example 1: A free 12/24 waiting 1 kv .5, B free 11/24 waiting 0
// kv .5, snapshot fixed. Without correction B would win ~11 times in a row.
func TestPickScoreSentCorrection(t *testing.T) {
	rdb, p := redistest.New(t)
	s := New(rdb, p, 10*time.Second, WithScore(Weights{1, 1, 1}))
	c := []Candidate{{"A", 1, 24}, {"B", 1, 24}}
	fill(t, rdb, p, "A", 12)
	fill(t, rdb, p, "B", 13)
	writeLoad(t, rdb, p, "A", snap(1, "0.5", 12), 0)
	writeLoad(t, rdb, p, "B", snap(0, "0.5", 13), 0)
	var seq []string
	run, maxRun := 0, 0
	for i := 0; i < 12; i++ {
		got := pick(t, s, c)
		if !got.Scored {
			t.Fatal("expected scored pick")
		}
		if len(seq) > 0 && seq[len(seq)-1] == got.Name {
			run++
		} else {
			run = 1
		}
		maxRun = max(maxRun, run)
		seq = append(seq, got.Name)
	}
	t.Logf("sequence %v max consecutive run %d", seq, maxRun)
	if maxRun > 2 {
		t.Fatalf("max consecutive run %d > 2: %v", maxRun, seq)
	}
}
