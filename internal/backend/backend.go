// Package backend describes the LLM backends a worker can call: the BACKENDS
// configuration, the HTTP call itself and the classification of its outcome.
//
// Backend URLs and served model names may come from secret environment
// variables (url_env, model_env), so no error or log line produced here ever
// contains a URL, a host name or a model name.
package backend

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

// Backend is one OpenAI-compatible server.
type Backend struct {
	Name           string `json:"name"`
	URL            string `json:"url,omitempty"`
	URLEnv         string `json:"url_env,omitempty"`
	Model          string `json:"model,omitempty"`
	ModelEnv       string `json:"model_env,omitempty"`
	Tier           int    `json:"tier"`
	MaxConcurrency int    `json:"max_concurrency"`
	// MetricsInterval overrides the collector's scrape interval for this
	// backend (Go duration string). Workers and the gateway ignore it; it is
	// here so they accept the shared BACKENDS value.
	MetricsInterval string `json:"metrics_interval,omitempty"`
}

// ScrapeInterval returns the backend's metrics_interval, or def when unset.
func (b Backend) ScrapeInterval(def time.Duration) time.Duration {
	if b.MetricsInterval == "" {
		return def
	}
	d, err := time.ParseDuration(b.MetricsInterval)
	if err != nil || d <= 0 {
		return def // ParseList rejects such values; def only guards hand-built structs
	}
	return d
}

var nameRE = regexp.MustCompile(`^[a-z0-9-]+$`)

// ParseList parses and validates the BACKENDS JSON array. getenv resolves
// url_env and model_env. The returned backends always have URL and Model filled in.
func ParseList(raw string, getenv func(string) string) ([]Backend, error) {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	var list []Backend
	if err := dec.Decode(&list); err != nil {
		return nil, fmt.Errorf("backends: invalid JSON: %w", err)
	}
	if dec.More() {
		return nil, errors.New("backends: trailing data after JSON array")
	}
	if len(list) == 0 {
		return nil, errors.New("backends: at least one backend is required")
	}
	seen := map[string]bool{}
	var errs []error
	for i := range list {
		b := &list[i]
		fail := func(format string, args ...any) {
			errs = append(errs, fmt.Errorf("backends[%d]: "+format, append([]any{i}, args...)...))
		}
		switch {
		case !nameRE.MatchString(b.Name):
			fail("name must match [a-z0-9-]+")
		case seen[b.Name]:
			fail("duplicate name %q", b.Name)
		}
		seen[b.Name] = true
		switch {
		case b.Model != "" && b.ModelEnv != "":
			fail("model and model_env are mutually exclusive")
		case b.Model == "" && b.ModelEnv == "":
			fail("one of model or model_env is required")
		case b.ModelEnv != "":
			// The value is a secret: only the variable name may appear in errors.
			v := getenv(b.ModelEnv)
			if v == "" {
				fail("model_env %s is empty or unset", b.ModelEnv)
			} else {
				b.Model = v
			}
		}
		if b.Tier < 1 {
			fail("tier must be >= 1")
		}
		if b.MaxConcurrency < 1 {
			fail("max_concurrency must be >= 1")
		}
		if b.MetricsInterval != "" {
			if d, err := time.ParseDuration(b.MetricsInterval); err != nil || d <= 0 {
				fail("metrics_interval must be a positive Go duration") // never echo the value
			}
		}
		switch {
		case b.URL != "" && b.URLEnv != "":
			fail("url and url_env are mutually exclusive")
		case b.URL == "" && b.URLEnv == "":
			fail("one of url or url_env is required")
		case b.URLEnv != "":
			// The value is a secret: only the variable name may appear in errors.
			v := getenv(b.URLEnv)
			if v == "" {
				fail("url_env %s is empty or unset", b.URLEnv)
				continue
			}
			b.URL = v
		}
		if b.URL != "" {
			u, err := url.Parse(b.URL)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
				fail("url is not a valid http(s) URL") // never echo the value
				continue
			}
			b.URL = strings.TrimRight(b.URL, "/")
		}
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return list, nil
}

// Result is the classified outcome of one backend call.
type Result int

const (
	OK          Result = iota // 2xx
	ClientError               // 4xx except 429: the request itself is wrong
	Busy                      // 429: the backend is saturated, not broken
	Error                     // 5xx, connection failure, anything else
	Timeout                   // the call ran out of time
)

func (r Result) String() string {
	switch r {
	case OK:
		return "ok"
	case ClientError:
		return "client_error"
	case Busy:
		return "busy"
	case Timeout:
		return "timeout"
	default:
		return "error"
	}
}

// Classify maps a Chat outcome to a Result (architecture §6).
func Classify(status int, err error) Result {
	if err != nil {
		var ne net.Error
		if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout()) {
			return Timeout
		}
		return Error
	}
	switch {
	case status >= 200 && status < 300:
		return OK
	case status == http.StatusTooManyRequests:
		return Busy
	case status >= 400 && status < 500:
		return ClientError
	default:
		return Error
	}
}

// ErrBadBody means the job body is not a JSON object (not the backend's fault).
var ErrBadBody = errors.New("backend: request body is not a JSON object")

// requestError hides the underlying transport error text (which names the
// address) but keeps it reachable through Unwrap for classification.
type requestError struct {
	backend string
	cause   error
}

func (e *requestError) Error() string { return "backend " + e.backend + ": request failed" }
func (e *requestError) Unwrap() error { return e.cause }

// maxResponseBytes bounds what a worker keeps from a backend response.
const maxResponseBytes = 8 << 20

// Client calls backends over HTTP.
type Client struct{ hc *http.Client }

// NewClient returns a Client. A nil hc gets a pooled transport; there is no
// client-wide timeout because every call carries its own context deadline.
func NewClient(hc *http.Client) *Client {
	if hc == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.MaxIdleConnsPerHost = 32
		hc = &http.Client{Transport: tr}
	}
	return &Client{hc: hc}
}

// Chat posts body to b's chat completions endpoint after replacing "model"
// with b.Model. Other fields pass through untouched. The response body is
// returned as is.
func (c *Client) Chat(ctx context.Context, b Backend, body []byte) (int, []byte, error) {
	req, err := newChatRequest(ctx, b, body)
	if err != nil {
		return 0, nil, err
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return 0, nil, doError(b, err)
	}
	defer resp.Body.Close() //nolint:errcheck // read-only body
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return 0, nil, &requestError{backend: b.Name, cause: err}
	}
	return resp.StatusCode, data, nil
}

// newChatRequest builds the chat completions request with "model" replaced by b.Model.
func newChatRequest(ctx context.Context, b Backend, body []byte) (*http.Request, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil || obj == nil {
		return nil, ErrBadBody
	}
	m, err := json.Marshal(b.Model)
	if err != nil {
		return nil, fmt.Errorf("backend %s: model: %w", b.Name, err)
	}
	obj["model"] = m
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("backend %s: encode: %w", b.Name, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.URL+"/v1/chat/completions", bytes.NewReader(out))
	if err != nil {
		return nil, &requestError{backend: b.Name, cause: errors.New("bad request")}
	}
	req.Header.Set("Content-Type", "application/json")
	return req, nil
}

// doError strips the URL (which names the address) from a transport error.
func doError(b Backend, err error) error { return RequestError(b.Name, err) }

// RequestError wraps a transport error of a call to backend name so that its
// text carries only the backend name: the URL (an address) and the underlying
// error text are dropped from Error() but the cause stays reachable through
// Unwrap for errors.Is / errors.As.
func RequestError(name string, err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		err = ue.Err
	}
	return &requestError{backend: name, cause: err}
}

// ErrStreamBroken means the stream ended or failed before its [DONE] line.
var ErrStreamBroken = errors.New("backend: stream ended without [DONE]")

// ErrLineTooLong means one SSE line exceeded maxStreamLine.
var ErrLineTooLong = errors.New("backend: stream line too long")

// maxStreamLine bounds one SSE line.
const maxStreamLine = 1 << 20

// streamError hides the transport error text like requestError and matches
// ErrStreamBroken as well as the cause (so context errors stay detectable).
type streamError struct {
	backend string
	cause   error
}

func (e *streamError) Error() string   { return "backend " + e.backend + ": stream broken" }
func (e *streamError) Unwrap() []error { return []error{ErrStreamBroken, e.cause} }

// Stream reads the SSE body of a streamed chat completion.
type Stream struct {
	name string
	body io.ReadCloser
	sc   *bufio.Scanner
	err  error // sticky terminal result
}

// ChatStream posts body like Chat (same model replacement) and returns the
// response as a stream. A non-2xx status is read in full like Chat does and
// returned as errBody with a nil *Stream. For 2xx the caller must Close the stream.
func (c *Client) ChatStream(ctx context.Context, b Backend, body []byte) (st *Stream, status int, errBody []byte, err error) {
	req, err := newChatRequest(ctx, b, body)
	if err != nil {
		return nil, 0, nil, err
	}
	req.Header.Set("Accept", "text/event-stream")
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, 0, nil, doError(b, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close() //nolint:errcheck // read-only body
		data, rerr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
		if rerr != nil {
			return nil, 0, nil, &requestError{backend: b.Name, cause: rerr}
		}
		return nil, resp.StatusCode, data, nil
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64<<10), maxStreamLine)
	return &Stream{name: b.Name, body: resp.Body, sc: sc}, resp.StatusCode, nil, nil
}

// Next returns the content of the next SSE "data:" line. Empty lines, ":"
// comments and other fields are skipped. "[DONE]" gives io.EOF; a stream that
// ends or fails without it gives an error matching ErrStreamBroken (a read
// failure also matches its cause, e.g. context.Canceled). After an error every
// call returns the same error.
func (s *Stream) Next() (string, error) {
	if s.err != nil {
		return "", s.err
	}
	for s.sc.Scan() {
		line := s.sc.Text()
		rest, ok := strings.CutPrefix(line, "data:")
		if !ok {
			continue // blank separator, ": comment", event:, id:, retry:
		}
		rest = strings.TrimPrefix(rest, " ")
		if rest == "[DONE]" {
			s.err = io.EOF
			return "", s.err
		}
		return rest, nil
	}
	switch err := s.sc.Err(); {
	case errors.Is(err, bufio.ErrTooLong):
		s.err = fmt.Errorf("backend %s: %w", s.name, ErrLineTooLong)
	case err != nil:
		s.err = &streamError{backend: s.name, cause: err}
	default:
		s.err = &streamError{backend: s.name, cause: io.ErrUnexpectedEOF}
	}
	return "", s.err
}

// Close closes the response body.
func (s *Stream) Close() error { return s.body.Close() }
