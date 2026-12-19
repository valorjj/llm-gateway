package main

import (
	"testing"
	"time"
)

func TestLoadStreamSettings(t *testing.T) {
	t.Setenv("REDIS_ADDR", "redis:6379")
	s, err := load()
	if err != nil {
		t.Fatal(err)
	}
	if s.gw.StreamIdleTimeout != 10*time.Second || s.gw.StreamMaxDuration != 35*time.Second {
		t.Fatalf("defaults: idle %v max %v", s.gw.StreamIdleTimeout, s.gw.StreamMaxDuration)
	}
	for _, env := range []map[string]string{
		{"STREAM_IDLE_TIMEOUT": "0s"},
		{"STREAM_IDLE_TIMEOUT": "40s"}, // not below STREAM_MAX_DURATION 35s
		{"STREAM_MAX_DURATION": "5s"},
	} {
		for k, v := range env {
			t.Setenv(k, v)
		}
		if _, err := load(); err == nil {
			t.Fatalf("%v: expected a config error", env)
		}
		for k := range env {
			t.Setenv(k, "")
		}
	}
}

func TestLoadMetricsAddr(t *testing.T) {
	t.Setenv("REDIS_ADDR", "redis:6379")
	s, err := load()
	if err != nil {
		t.Fatal(err)
	}
	if s.metricsAddr != ":8002" {
		t.Fatalf("default metrics addr %q", s.metricsAddr)
	}
	t.Setenv("METRICS_ADDR", ":8000") // same as the default LISTEN_ADDR
	if _, err := load(); err == nil {
		t.Fatal("same address for API and metrics: expected a config error")
	}
}
