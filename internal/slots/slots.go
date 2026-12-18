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

// Slots hands out and takes back leases.
type Slots struct {
	rdb    redis.UniversalClient
	prefix string
	lease  time.Duration
}

// New returns a Slots whose keys live under prefix. lease is how long a slot
// is held before it expires on its own; it must be at least 1ms.
func New(rdb redis.UniversalClient, prefix string, lease time.Duration) *Slots {
	return &Slots{rdb: rdb, prefix: prefix, lease: lease}
}

func (s *Slots) key(name string) string { return s.prefix + "slots:" + name }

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

// Acquire takes a slot on the candidate with the lowest tier that has room,
// preferring the most free slots within the tier (ties: argument order).
// ok is false when every candidate is full or cands is empty.
func (s *Slots) Acquire(ctx context.Context, cands []Candidate) (name, token string, ok bool, err error) {
	if len(cands) == 0 {
		return "", "", false, nil
	}
	token, err = newToken()
	if err != nil {
		return "", "", false, err
	}
	keys := make([]string, len(cands))
	args := make([]any, 0, 2+2*len(cands))
	args = append(args, s.lease.Milliseconds(), token)
	for i, c := range cands {
		keys[i] = s.key(c.Name)
		args = append(args, c.Tier, c.Limit)
	}
	idx, err := acquireScript.Run(ctx, s.rdb, keys, args...).Int()
	if err != nil {
		return "", "", false, fmt.Errorf("slots acquire: %w", err)
	}
	if idx == 0 {
		return "", "", false, nil
	}
	return cands[idx-1].Name, token, true, nil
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
