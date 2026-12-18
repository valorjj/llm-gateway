package slots

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed store.lua
var storeSrc string

var storeScript = redis.NewScript(storeSrc)

// StoreLoad writes backend name's load snapshot (load.go) atomically: expired
// leases are dropped, used = ZCARD of the slot set, the five fields are set
// and the key's TTL becomes maxAge. It returns the stored used. Invalid input
// (negative or non-finite values, kv outside [0,1], maxAge < 1ms) is rejected
// without writing.
func StoreLoad(ctx context.Context, rdb redis.UniversalClient, prefix, name string, waiting int64, kv float64, maxAge time.Duration) (int64, error) {
	if waiting < 0 {
		return 0, errors.New("slots store: waiting must be >= 0")
	}
	if math.IsNaN(kv) || math.IsInf(kv, 0) || kv < 0 || kv > 1 {
		return 0, errors.New("slots store: kv must be in [0,1]")
	}
	ms := maxAge.Milliseconds()
	if ms < 1 {
		return 0, errors.New("slots store: max age must be at least 1ms")
	}
	keys := []string{SlotKey(prefix, name), LoadKey(prefix, name)}
	used, err := storeScript.Run(ctx, rdb, keys,
		strconv.FormatInt(waiting, 10), strconv.FormatFloat(kv, 'g', -1, 64), strconv.FormatInt(ms, 10)).Int64()
	if err != nil {
		return 0, fmt.Errorf("slots store: %w", err)
	}
	return used, nil
}
