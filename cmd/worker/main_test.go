package main

import (
	"strings"
	"testing"
)

const goodBackends = `[{"name":"a","url":"http://a:8000","model":"m","tier":1,"max_concurrency":4}]`

func TestLoad(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		wantErr string // substring; "" = ok
	}{
		{"defaults", map[string]string{"REDIS_ADDR": "r:6379", "BACKENDS": goodBackends}, ""},
		{"missing redis", map[string]string{"BACKENDS": goodBackends}, "REDIS_ADDR"},
		{"missing backends", map[string]string{"REDIS_ADDR": "r:6379"}, "BACKENDS"},
		{"bad backends", map[string]string{"REDIS_ADDR": "r:6379", "BACKENDS": `[]`}, "BACKENDS"},
		{"claim idle below 3x heartbeat", map[string]string{
			"REDIS_ADDR": "r:6379", "BACKENDS": goodBackends,
			"HEARTBEAT_INTERVAL": "5s", "CLAIM_MIN_IDLE": "14s"}, "CLAIM_MIN_IDLE"},
		{"claim idle exactly 3x", map[string]string{
			"REDIS_ADDR": "r:6379", "BACKENDS": goodBackends,
			"HEARTBEAT_INTERVAL": "5s", "CLAIM_MIN_IDLE": "15s"}, ""},
		{"slot lease below 2x heartbeat", map[string]string{
			"REDIS_ADDR": "r:6379", "BACKENDS": goodBackends,
			"HEARTBEAT_INTERVAL": "5s", "SLOT_LEASE": "9s"}, "SLOT_LEASE"},
		{"stream max too long for shutdown", map[string]string{
			"REDIS_ADDR": "r:6379", "BACKENDS": goodBackends,
			"STREAM_MAX_DURATION": "36s", "SHUTDOWN_TIMEOUT": "40s"}, "STREAM_MAX_DURATION"},
		{"idle not below max", map[string]string{
			"REDIS_ADDR": "r:6379", "BACKENDS": goodBackends,
			"STREAM_IDLE_TIMEOUT": "35s", "STREAM_MAX_DURATION": "35s"}, "STREAM_IDLE_TIMEOUT"},
		{"zero cancel poll", map[string]string{
			"REDIS_ADDR": "r:6379", "BACKENDS": goodBackends, "CANCEL_POLL_INTERVAL": "0s"}, "CANCEL_POLL_INTERVAL"},
		{"bad duration", map[string]string{"REDIS_ADDR": "r:6379", "BACKENDS": goodBackends, "ATTEMPT_TIMEOUT": "soon"}, "ATTEMPT_TIMEOUT"},
		{"score mode ok", map[string]string{"REDIS_ADDR": "r:6379", "BACKENDS": goodBackends, "ROUTING_MODE": "score", "SCORE_WEIGHTS": "2,1,0"}, ""},
		{"bad routing mode", map[string]string{"REDIS_ADDR": "r:6379", "BACKENDS": goodBackends, "ROUTING_MODE": "random"}, "ROUTING_MODE"},
		{"weights all zero", map[string]string{"REDIS_ADDR": "r:6379", "BACKENDS": goodBackends, "SCORE_WEIGHTS": "0,0,0"}, "SCORE_WEIGHTS"},
		{"weights negative", map[string]string{"REDIS_ADDR": "r:6379", "BACKENDS": goodBackends, "SCORE_WEIGHTS": "1,-1,1"}, "SCORE_WEIGHTS"},
		{"weights NaN", map[string]string{"REDIS_ADDR": "r:6379", "BACKENDS": goodBackends, "SCORE_WEIGHTS": "1,NaN,1"}, "SCORE_WEIGHTS"},
		{"weights Inf", map[string]string{"REDIS_ADDR": "r:6379", "BACKENDS": goodBackends, "SCORE_WEIGHTS": "1,Inf,1"}, "SCORE_WEIGHTS"},
		{"weights wrong count", map[string]string{"REDIS_ADDR": "r:6379", "BACKENDS": goodBackends, "SCORE_WEIGHTS": "1,1"}, "SCORE_WEIGHTS"},
		{"zero concurrency", map[string]string{"REDIS_ADDR": "r:6379", "BACKENDS": goodBackends, "WORKER_CONCURRENCY": "0"}, "WORKER_CONCURRENCY"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, k := range []string{"REDIS_ADDR", "BACKENDS", "HEARTBEAT_INTERVAL", "CLAIM_MIN_IDLE", "ATTEMPT_TIMEOUT", "WORKER_CONCURRENCY", "POD_NAME",
				"SLOT_LEASE", "STREAM_MAX_DURATION", "STREAM_IDLE_TIMEOUT", "SHUTDOWN_TIMEOUT", "CANCEL_POLL_INTERVAL", "ROUTING_MODE", "SCORE_WEIGHTS"} {
				t.Setenv(k, "")
			}
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			s, err := load()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if s.opts.Concurrency != 4 || s.opts.MaxAttempts != 3 || len(s.opts.Backends) != 1 {
					t.Fatalf("defaults not applied: %+v", s.opts)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestLoadURLEnvNotLeaked(t *testing.T) {
	t.Setenv("REDIS_ADDR", "r:6379")
	t.Setenv("VLLM_URL", "http://secret-host.internal:1234")
	t.Setenv("BACKENDS", `[{"name":"v","url_env":"VLLM_URL","url":"http://x","model":"m","tier":1,"max_concurrency":1}]`)
	_, err := load()
	if err == nil || strings.Contains(err.Error(), "secret-host") {
		t.Fatalf("err = %v", err)
	}
}
