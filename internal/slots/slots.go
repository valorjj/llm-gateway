// Package slots limits concurrent work per backend across all workers using
// leased slots in Redis (architecture.md §5). A slot is a member of a sorted
// set whose score is its expiry in Redis time, so a crashed worker's slot frees
// itself when the lease runs out.
package slots

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed acquire.lua
var acquireSrc string

//go:embed has_capacity.lua
var hasCapacitySrc string

//go:embed renew.lua
var renewSrc string

var (
	renewScript       = redis.NewScript(renewSrc)
	acquireScript     = redis.NewScript(acquireSrc)
	hasCapacityScript = redis.NewScript(hasCapacitySrc)
)

// Candidate is a backend a request may be sent to. Lower Tier is preferred.
type Candidate struct {
	Name  string
	Tier  int
	Limit int
}

// Weights are the score weights of ModeScore (ADR-057):
// score = A*free/limit + B*(1 - min(1, estimated waiting/limit)) + C*(1 - kv).
type Weights struct{ A, B, C float64 }

// Slots hands out and takes back leases.
type Slots struct {
	rdb    redis.UniversalClient
	prefix string
	lease  time.Duration
	score  bool
	w      Weights
}

// Option configures New.
type Option func(*Slots)

// WithScore makes Pick choose within a tier by score when every candidate with
// room has fresh load metrics; otherwise it falls back to most free slots.
// The default (no option) is always most free slots.
func WithScore(w Weights) Option { return func(s *Slots) { s.score, s.w = true, w } }

// New returns a Slots whose keys live under prefix. lease is how long a slot
// is held before it expires on its own; it must be at least 1ms.
func New(rdb redis.UniversalClient, prefix string, lease time.Duration, opts ...Option) *Slots {
	s := &Slots{rdb: rdb, prefix: prefix, lease: lease}
	for _, o := range opts {
		o(s)
	}
	return s
}

func (s *Slots) key(name string) string { return SlotKey(s.prefix, name) }

// HasCapacity reports whether any candidate has a free slot, without taking one.
func (s *Slots) HasCapacity(ctx context.Context, cands []Candidate) (bool, error) {
	if len(cands) == 0 {
		return false, nil
	}
	keys := make([]string, len(cands))
	args := make([]any, len(cands))
	for i, c := range cands {
		keys[i] = s.key(c.Name)
		args[i] = c.Limit
	}
	n, err := hasCapacityScript.Run(ctx, s.rdb, keys, args...).Int()
	if err != nil {
		return false, fmt.Errorf("slots has_capacity: %w", err)
	}
	return n == 1, nil
}

// Picked is the result of Pick.
type Picked struct {
	Name   string
	Token  string
	Scored bool // true when chosen by score, false when by free slots
}

// Acquire takes a slot on the candidate with the lowest tier that has room,
// preferring the most free slots within the tier (ties: argument order), or by
// score when configured with WithScore (see Pick).
// ok is false when every candidate is full or cands is empty.
func (s *Slots) Acquire(ctx context.Context, cands []Candidate) (name, token string, ok bool, err error) {
	p, ok, err := s.Pick(ctx, cands)
	return p.Name, p.Token, ok, err
}

// Pick takes a slot like Acquire and also reports how it chose.
func (s *Slots) Pick(ctx context.Context, cands []Candidate) (Picked, bool, error) {
	if len(cands) == 0 {
		return Picked{}, false, nil
	}
	token, err := newToken()
	if err != nil {
		return Picked{}, false, err
	}
	n := len(cands)
	keys := make([]string, 2*n)
	args := make([]any, 0, 6+2*n)
	mode := 0
	if s.score {
		mode = 1
	}
	args = append(args, s.lease.Milliseconds(), token, mode, s.w.A, s.w.B, s.w.C)
	for i, c := range cands {
		keys[i] = s.key(c.Name)
		keys[n+i] = LoadKey(s.prefix, c.Name)
		args = append(args, c.Tier, c.Limit)
	}
	res, err := acquireScript.Run(ctx, s.rdb, keys, args...).Slice()
	if err != nil {
		return Picked{}, false, fmt.Errorf("slots acquire: %w", err)
	}
	if len(res) != 2 {
		return Picked{}, false, fmt.Errorf("slots acquire: unexpected reply length %d", len(res))
	}
	idx, _ := res[0].(int64)
	scored, _ := res[1].(int64)
	if idx < 1 || int(idx) > n {
		return Picked{}, false, nil
	}
	return Picked{Name: cands[idx-1].Name, Token: token, Scored: scored == 1}, true, nil
}

// Renew extends a held slot to now + lease (Redis time). It returns false when
// the token is no longer held (released or expired), in which case nothing is
// written: an expired slot is never revived, since another Acquire may already
// have counted the room as free.
func (s *Slots) Renew(ctx context.Context, name, token string) (bool, error) {
	n, err := renewScript.Run(ctx, s.rdb, []string{s.key(name)}, s.lease.Milliseconds(), token).Int()
	if err != nil {
		return false, fmt.Errorf("slots renew: %w", err)
	}
	return n == 1, nil
}

// Release gives a slot back. Releasing an expired or unknown token is not an error.
func (s *Slots) Release(ctx context.Context, name, token string) error {
	if err := s.rdb.ZRem(ctx, s.key(name), token).Err(); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("slots release: %w", err)
	}
	return nil
}

func newToken() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("slots token: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}
