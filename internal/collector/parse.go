package collector

import (
	"bytes"
	"errors"
	"io"
	"math"
	"strconv"
)

// maxBodyBytes bounds the /metrics body the collector reads.
const maxBodyBytes = 4 << 20

const (
	metricWaiting = "vllm:num_requests_waiting"
	metricKV      = "vllm:kv_cache_usage_perc"
)

var (
	// ErrMissing means the body lacked a usable sample of waiting or kv.
	ErrMissing = errors.New("collector: metric missing")
	// ErrTooLarge means the body exceeded maxBodyBytes.
	ErrTooLarge = errors.New("collector: metrics body too large")
)

// Sample is what the collector keeps of one /metrics body.
type Sample struct {
	Waiting float64 // sum over label sets
	KV      float64 // max over label sets, clamped to [0,1]
}

// Parse reads Prometheus text exposition from r and extracts the two
// vllm samples. Labels are never interpreted (the served model name is a
// label value and must not be read). Error texts never include body content.
func Parse(r io.Reader) (Sample, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxBodyBytes+1))
	if err != nil {
		return Sample{}, errors.New("collector: reading metrics body failed") // cause text may name the address
	}
	if len(data) > maxBodyBytes {
		return Sample{}, ErrTooLarge
	}
	var s Sample
	var haveW, haveK bool
	for _, line := range bytes.Split(data, []byte{'\n'}) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || line[0] == '#' {
			continue
		}
		end := bytes.IndexAny(line, "{ \t")
		if end < 0 {
			continue
		}
		name := string(line[:end])
		if name != metricWaiting && name != metricKV {
			continue
		}
		rest := line[end:]
		if rest[0] == '{' {
			c := bytes.LastIndexByte(rest, '}')
			if c < 0 {
				continue
			}
			rest = rest[c+1:]
		}
		fields := bytes.Fields(rest)
		if len(fields) == 0 {
			continue
		}
		v, err := strconv.ParseFloat(string(fields[0]), 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			continue
		}
		if name == metricWaiting {
			s.Waiting += v
			haveW = true
		} else {
			if v > s.KV {
				s.KV = v
			}
			haveK = true
		}
	}
	if !haveW || !haveK {
		return Sample{}, ErrMissing
	}
	s.KV = math.Min(s.KV, 1)
	if math.IsInf(s.Waiting, 0) {
		s.Waiting = math.MaxInt32
	}
	return s, nil
}
