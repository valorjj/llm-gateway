package config

import (
	"strings"
	"testing"
	"time"
)

func loader(env map[string]string) *Loader {
	return NewLoaderFunc(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
}

func TestLoaderValues(t *testing.T) {
	l := loader(map[string]string{"S": "x", "I": "7", "F": "0.5", "D": "1500ms", "R": "req"})
	if got := l.String("S", "d"); got != "x" {
		t.Errorf("String = %q", got)
	}
	if got := l.String("MISSING", "d"); got != "d" {
		t.Errorf("String default = %q", got)
	}
	if got := l.Int("I", 1); got != 7 {
		t.Errorf("Int = %d", got)
	}
	if got := l.Float("F", 1); got != 0.5 {
		t.Errorf("Float = %v", got)
	}
	if got := l.Duration("D", time.Second); got != 1500*time.Millisecond {
		t.Errorf("Duration = %v", got)
	}
	if got := l.Required("R"); got != "req" {
		t.Errorf("Required = %q", got)
	}
	if err := l.Err(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoaderErrors(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		read func(*Loader)
		want []string
	}{
		{"required missing", nil, func(l *Loader) { l.Required("REDIS_ADDR") }, []string{"REDIS_ADDR"}},
		{"required empty", map[string]string{"A": ""}, func(l *Loader) { l.Required("A") }, []string{"A"}},
		{"bad duration", map[string]string{"T": "10x"}, func(l *Loader) { l.Duration("T", time.Second) }, []string{"T", "10x"}},
		{"bad int", map[string]string{"N": "abc"}, func(l *Loader) { l.Int("N", 1) }, []string{"N"}},
		{"bad float", map[string]string{"F": "abc"}, func(l *Loader) { l.Float("F", 1) }, []string{"F"}},
		{"many at once", map[string]string{"T": "bad", "N": "bad"}, func(l *Loader) {
			l.Required("REDIS_ADDR")
			l.Duration("T", time.Second)
			l.Int("N", 1)
		}, []string{"REDIS_ADDR", "T", "N"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := loader(tt.env)
			tt.read(l)
			err := l.Err()
			if err == nil {
				t.Fatal("want error")
			}
			for _, w := range tt.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q lacks %q", err, w)
				}
			}
		})
	}
}

func TestErrorfCollected(t *testing.T) {
	l := loader(nil)
	l.Errorf("CLAIM_MIN_IDLE must be >= 3 x HEARTBEAT_INTERVAL")
	if err := l.Err(); err == nil || !strings.Contains(err.Error(), "CLAIM_MIN_IDLE") {
		t.Fatalf("err = %v", err)
	}
}
