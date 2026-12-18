package slots

// Backend load snapshot written by the collector and read by acquire.lua
// (ADR-054 ~ 063, architecture.md §5). This file is the contract between the
// two; T22 writes the hash, T23 reads it.
//
// Key: <prefix>load:<backend> — a hash with these fields:
//
//	waiting  integer >= 0   vllm:num_requests_waiting (summed over label sets)
//	kv       float in [0,1] vllm:kv_cache_usage_perc (max over label sets)
//	used     integer >= 0   slot leases held for this backend when written (ZCARD)
//	at       integer        Redis TIME in ms when written
//	max_age  integer > 0    ms after at that the snapshot counts as fresh (3 × scrape interval)
//
// The key's TTL equals max_age. A missing key, a missing or non-finite field,
// waiting or used < 0, max_age <= 0, at in the future, or now - at > max_age
// all mean "no metrics" for that backend. kv outside [0,1] is clamped, not rejected.
const (
	LoadFieldWaiting = "waiting"
	LoadFieldKV      = "kv"
	LoadFieldUsed    = "used"
	LoadFieldAt      = "at"
	LoadFieldMaxAge  = "max_age"
)

// LoadKey returns the Redis key of backend name's load snapshot.
func LoadKey(prefix, name string) string { return prefix + "load:" + name }

// SlotKey returns the Redis key of backend name's slot sorted set.
func SlotKey(prefix, name string) string { return prefix + "slots:" + name }
