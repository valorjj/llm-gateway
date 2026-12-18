// Package queue wraps the Redis Stream + consumer group that carries jobs from
// the gateway to workers (architecture.md §3).
package queue

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed heartbeat.lua
var heartbeatSrc string

//go:embed delconsumer.lua
var delConsumerSrc string

const (
	groupName = "workers"
	maxLen    = 10000 // safety net: XADD MAXLEN ~
)

// JobVersion is the job format this build understands. Jobs carry "v" (absent
// means 1); a worker leaves jobs with a higher version alone (ADR-049).
const JobVersion = 2

// Job is one queued request.
type Job struct {
	Version int  // job format version; 1 when the entry has no "v" field
	Stream  bool // the client asked for SSE streaming

	ID         string
	ReplyTo    string
	DeadlineMS int64
	EnqueuedMS int64
	Body       []byte
}

// Delivery is a Job as handed to a consumer.
type Delivery struct {
	StreamID   string
	Job        Job
	Deliveries int64
}

// Queue is a handle on the job stream under a key prefix.
type Queue struct {
	rdb       redis.Cmdable
	stream    string
	heartbeat *redis.Script
	delCons   *redis.Script
}

// New returns a Queue whose keys are prefix+"jobs" (group "workers").
func New(rdb redis.Cmdable, prefix string) *Queue {
	return &Queue{
		rdb:       rdb,
		stream:    prefix + "jobs",
		heartbeat: redis.NewScript(heartbeatSrc),
		delCons:   redis.NewScript(delConsumerSrc),
	}
}

func isNoGroup(err error) bool {
	return err != nil && strings.Contains(err.Error(), "NOGROUP")
}

// EnsureGroup creates the group (start ID 0, MKSTREAM); an existing group is fine.
func (q *Queue) EnsureGroup(ctx context.Context) error {
	err := q.rdb.XGroupCreateMkStream(ctx, q.stream, groupName, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return fmt.Errorf("queue: create group: %w", err)
	}
	return nil
}

// Enqueue appends a job.
func (q *Queue) Enqueue(ctx context.Context, j Job) error {
	v := j.Version
	if v == 0 {
		v = JobVersion
	}
	stream := "0"
	if j.Stream {
		stream = "1"
	}
	err := q.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: q.stream,
		MaxLen: maxLen,
		Approx: true,
		Values: map[string]interface{}{
			"id":          j.ID,
			"reply_to":    j.ReplyTo,
			"deadline_ms": j.DeadlineMS,
			"enqueued_ms": j.EnqueuedMS,
			"body":        j.Body,
			"v":           v,
			"stream":      stream,
		},
	}).Err()
	if err != nil {
		return fmt.Errorf("queue: enqueue: %w", err)
	}
	return nil
}

func decode(m redis.XMessage) (Job, error) {
	str := func(k string) string {
		s, _ := m.Values[k].(string)
		return s
	}
	num := func(k string) (int64, error) {
		return strconv.ParseInt(str(k), 10, 64)
	}
	var j Job
	var err error
	j.ID = str("id")
	j.ReplyTo = str("reply_to")
	j.Body = []byte(str("body"))
	j.Stream = str("stream") == "1"
	// A missing or unparsable "v" means the original format. A higher version
	// is returned as is: the worker decides what to do with it (ADR-049).
	j.Version = 1
	if n, perr := strconv.Atoi(str("v")); perr == nil && n >= 1 {
		j.Version = n
	}
	if j.DeadlineMS, err = num("deadline_ms"); err != nil {
		return Job{}, fmt.Errorf("queue: bad deadline_ms in %s: %w", m.ID, err)
	}
	if j.EnqueuedMS, err = num("enqueued_ms"); err != nil {
		return Job{}, fmt.Errorf("queue: bad enqueued_ms in %s: %w", m.ID, err)
	}
	return j, nil
}

// ErrBadEntry marks a stream entry whose fields could not be decoded. The
// entry has already been acknowledged and deleted so it cannot loop forever.
var ErrBadEntry = errors.New("queue: bad entry")

// drop removes an undecodable entry and wraps the decode error.
func (q *Queue) drop(ctx context.Context, id string, derr error) error {
	d := &Delivery{StreamID: id}
	if err := q.Done(ctx, d); err != nil {
		return fmt.Errorf("%w: %v (drop failed: %v)", ErrBadEntry, derr, err)
	}
	return fmt.Errorf("%w: %v", ErrBadEntry, derr)
}

// Read fetches one new job for consumer, blocking up to block (must be > 0).
// It returns nil, nil when nothing arrived. NOGROUP triggers EnsureGroup + retry.
func (q *Queue) Read(ctx context.Context, consumer string, block time.Duration) (*Delivery, error) {
	for attempt := 0; ; attempt++ {
		res, err := q.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    groupName,
			Consumer: consumer,
			Streams:  []string{q.stream, ">"},
			Count:    1,
			Block:    block,
		}).Result()
		if errors.Is(err, redis.Nil) {
			return nil, nil
		}
		if isNoGroup(err) && attempt == 0 {
			if gerr := q.EnsureGroup(ctx); gerr != nil {
				return nil, gerr
			}
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("queue: read: %w", err)
		}
		for _, s := range res {
			for _, m := range s.Messages {
				j, derr := decode(m)
				if derr != nil {
					return nil, q.drop(ctx, m.ID, derr)
				}
				return &Delivery{StreamID: m.ID, Job: j, Deliveries: 1}, nil
			}
		}
		return nil, nil
	}
}

// Done acknowledges and deletes the entry.
func (q *Queue) Done(ctx context.Context, d *Delivery) error {
	pipe := q.rdb.TxPipeline()
	pipe.XAck(ctx, q.stream, groupName, d.StreamID)
	pipe.XDel(ctx, q.stream, d.StreamID)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("queue: done: %w", err)
	}
	return nil
}

// Heartbeat resets the entry's idle time if consumer still owns it.
func (q *Queue) Heartbeat(ctx context.Context, consumer string, d *Delivery) (bool, error) {
	n, err := q.heartbeat.Run(ctx, q.rdb, []string{q.stream}, groupName, consumer, d.StreamID).Int()
	if err != nil {
		return false, fmt.Errorf("queue: heartbeat: %w", err)
	}
	return n == 1, nil
}

// Reclaim takes over one entry idle for at least minIdle. Returns nil, nil if none.
// Entries already deleted from the stream are removed from the PEL by Redis
// (7.0+) and additionally XACKed here for safety.
func (q *Queue) Reclaim(ctx context.Context, consumer string, minIdle time.Duration) (*Delivery, error) {
	start := "0-0"
	for attempt, scans := 0, 0; scans < 16; scans++ {
		msgs, next, deleted, err := q.rdb.XAutoClaimWithDeleted(ctx, &redis.XAutoClaimArgs{
			Stream:   q.stream,
			Group:    groupName,
			Consumer: consumer,
			MinIdle:  minIdle,
			Start:    start,
			Count:    1,
		}).Result()
		if isNoGroup(err) && attempt == 0 {
			attempt++
			if gerr := q.EnsureGroup(ctx); gerr != nil {
				return nil, gerr
			}
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("queue: reclaim: %w", err)
		}
		if len(deleted) > 0 {
			ids := make([]string, len(deleted))
			copy(ids, deleted)
			if err := q.rdb.XAck(ctx, q.stream, groupName, ids...).Err(); err != nil {
				return nil, fmt.Errorf("queue: ack deleted: %w", err)
			}
		}
		if len(msgs) > 0 {
			m := msgs[0]
			j, derr := decode(m)
			if derr != nil {
				return nil, q.drop(ctx, m.ID, derr)
			}
			// XAUTOCLAIM increments the delivery counter; read it back.
			ext, err := q.rdb.XPendingExt(ctx, &redis.XPendingExtArgs{
				Stream: q.stream, Group: groupName, Start: m.ID, End: m.ID, Count: 1,
			}).Result()
			if err != nil {
				return nil, fmt.Errorf("queue: pending info: %w", err)
			}
			n := int64(2)
			if len(ext) > 0 {
				n = ext[0].RetryCount
			}
			return &Delivery{StreamID: m.ID, Job: j, Deliveries: n}, nil
		}
		if next == "0-0" || next == "" {
			return nil, nil
		}
		start = next
	}
	return nil, nil
}

// GroupStats returns the number of waiting entries (lag) and pending entries
// (delivered, not yet acknowledged).
//
// lag = max(0, XLEN - pending). Finished entries are XDELed, so XLEN counts
// waiting + in-flight entries and subtracting the group's pending leaves the
// waiting ones. Redis's own XINFO GROUPS "lag" is NOT used: out-of-order XDEL
// of finished entries makes it nil until the group catches up (ADR-029).
// When there is no stream or group yet, whatever is in the stream is waiting.
//
// yagni: XLEN and XINFO GROUPS are two round trips, not a pipeline or MULTI.
// A pipeline made go-redis (v9.24.1) open about twice the pool size in
// connections (TestConnectionsStayFixed), and a read straddling a Done only
// skews the value by one, which the clamp at 0 absorbs.
func (q *Queue) GroupStats(ctx context.Context) (lag, pending int64, err error) {
	n, err := q.rdb.XLen(ctx, q.stream).Result()
	if err != nil {
		return 0, 0, fmt.Errorf("queue: xlen: %w", err)
	}
	groups, err := q.rdb.XInfoGroups(ctx, q.stream).Result()
	if err != nil && !isNoGroup(err) && !strings.Contains(err.Error(), "no such key") {
		return 0, 0, fmt.Errorf("queue: group stats: %w", err)
	}
	for _, g := range groups {
		if g.Name == groupName {
			pending = g.Pending
			break
		}
	}
	if lag = n - pending; lag < 0 {
		lag = 0
	}
	return lag, pending, nil
}

// Lag is the number of waiting entries (see GroupStats).
func (q *Queue) Lag(ctx context.Context) (int64, error) {
	lag, _, err := q.GroupStats(ctx)
	return lag, err
}

// DeleteConsumer removes the consumer only if it has no pending entries.
func (q *Queue) DeleteConsumer(ctx context.Context, consumer string) (bool, error) {
	n, err := q.delCons.Run(ctx, q.rdb, []string{q.stream}, groupName, consumer).Int()
	if err != nil {
		return false, fmt.Errorf("queue: delete consumer: %w", err)
	}
	return n == 1, nil
}

// IdleConsumers lists consumers of the group that have no pending entries and
// have not touched the group for at least minIdle. "Touched" is Redis's idle
// time (any XREADGROUP/XAUTOCLAIM attempt, including a BLOCK that timed out),
// not inactive (last successful read): a live consumer polls every second even
// when the queue is empty, so only consumers whose process is gone are listed.
func (q *Queue) IdleConsumers(ctx context.Context, minIdle time.Duration) ([]string, error) {
	cs, err := q.rdb.XInfoConsumers(ctx, q.stream, groupName).Result()
	if isNoGroup(err) || (err != nil && strings.Contains(err.Error(), "no such key")) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("queue: list consumers: %w", err)
	}
	var out []string
	for _, c := range cs {
		if c.Pending == 0 && c.Idle >= minIdle {
			out = append(out, c.Name)
		}
	}
	return out, nil
}
