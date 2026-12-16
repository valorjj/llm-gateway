// Package config reads environment variables and collects every problem so
// that startup can fail once with a complete list.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"
)

// Loader reads settings from a lookup function (os.LookupEnv by default).
// Errors are accumulated; call Err once after reading everything.
type Loader struct {
	lookup func(string) (string, bool)
	errs   []error
}

// NewLoader returns a Loader backed by the process environment.
func NewLoader() *Loader { return NewLoaderFunc(os.LookupEnv) }

// NewLoaderFunc returns a Loader backed by lookup (used by tests).
func NewLoaderFunc(lookup func(string) (string, bool)) *Loader {
	return &Loader{lookup: lookup}
}

func (l *Loader) raw(key string) (string, bool) {
	v, ok := l.lookup(key)
	if !ok || v == "" {
		return "", false
	}
	return v, true
}

func (l *Loader) fail(key, format string, args ...any) {
	l.errs = append(l.errs, fmt.Errorf("%s: %s", key, fmt.Sprintf(format, args...)))
}

// String returns the value of key, or def when unset or empty.
func (l *Loader) String(key, def string) string {
	if v, ok := l.raw(key); ok {
		return v
	}
	return def
}

// Required returns the value of key; an unset or empty value is an error.
func (l *Loader) Required(key string) string {
	v, ok := l.raw(key)
	if !ok {
		l.fail(key, "required but not set")
	}
	return v
}

// Int returns key parsed as an int, or def when unset.
func (l *Loader) Int(key string, def int) int {
	v, ok := l.raw(key)
	if !ok {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		l.fail(key, "invalid integer %q", v)
		return def
	}
	return n
}

// Float returns key parsed as a float64, or def when unset.
func (l *Loader) Float(key string, def float64) float64 {
	v, ok := l.raw(key)
	if !ok {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		l.fail(key, "invalid number %q", v)
		return def
	}
	return f
}

// Duration returns key parsed with time.ParseDuration, or def when unset.
func (l *Loader) Duration(key string, def time.Duration) time.Duration {
	v, ok := l.raw(key)
	if !ok {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		l.fail(key, "invalid duration %q", v)
		return def
	}
	return d
}

// Errorf records a cross-field validation error (e.g. a relation between two
// values) so it is reported together with the parse errors.
func (l *Loader) Errorf(format string, args ...any) {
	l.errs = append(l.errs, fmt.Errorf(format, args...))
}

// Err returns all accumulated errors joined into one, or nil.
func (l *Loader) Err() error { return errors.Join(l.errs...) }
