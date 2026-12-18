package backend

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestParseList(t *testing.T) {
	const secret = "http://secret-host.internal:9999"
	tests := []struct {
		name    string
		json    string
		env     map[string]string
		wantErr string // substring; "" = success
	}{
		{"ok url", `[{"name":"a","url":"http://a:8000/","model":"m","tier":1,"max_concurrency":4}]`, nil, ""},
		{"ok url_env", `[{"name":"v","url_env":"VLLM_URL","model":"m","tier":1,"max_concurrency":4}]`, map[string]string{"VLLM_URL": secret}, ""},
		{"duplicate name", `[{"name":"a","url":"http://a","model":"m","tier":1,"max_concurrency":1},{"name":"a","url":"http://b","model":"m","tier":1,"max_concurrency":1}]`, nil, "duplicate name"},
		{"both url and url_env", `[{"name":"a","url":"http://a","url_env":"X","model":"m","tier":1,"max_concurrency":1}]`, map[string]string{"X": secret}, "mutually exclusive"},
		{"neither", `[{"name":"a","model":"m","tier":1,"max_concurrency":1}]`, nil, "url or url_env"},
		{"tier 0", `[{"name":"a","url":"http://a","model":"m","tier":0,"max_concurrency":1}]`, nil, "tier"},
		{"max_concurrency 0", `[{"name":"a","url":"http://a","model":"m","tier":1,"max_concurrency":0}]`, nil, "max_concurrency"},
		{"missing model", `[{"name":"a","url":"http://a","tier":1,"max_concurrency":1}]`, nil, "one of model or model_env"},
		{"ok model_env", `[{"name":"v","url":"http://v","model_env":"VM","tier":1,"max_concurrency":1}]`, map[string]string{"VM": "secret-model"}, ""},
		{"both model and model_env", `[{"name":"v","url":"http://v","model":"m","model_env":"VM","tier":1,"max_concurrency":1}]`, map[string]string{"VM": "secret-model"}, "model and model_env are mutually exclusive"},
		{"model_env empty", `[{"name":"v","url":"http://v","model_env":"VM","tier":1,"max_concurrency":1}]`, map[string]string{"VM": ""}, "VM is empty or unset"},
		{"bad name", `[{"name":"A_b","url":"http://a","model":"m","tier":1,"max_concurrency":1}]`, nil, "name must match"},
		{"bad json", `[{`, nil, "invalid JSON"},
		{"unknown field", `[{"name":"a","url":"http://a","model":"m","tier":1,"max_concurency":1}]`, nil, "invalid JSON"},
		{"empty list", `[]`, nil, "at least one"},
		{"url_env unset", `[{"name":"v","url_env":"NOPE","model":"m","tier":1,"max_concurrency":1}]`, nil, "NOPE"},
		{"bad url", `[{"name":"a","url":"not a url","model":"m","tier":1,"max_concurrency":1}]`, nil, "valid http"},
		{"bad url from env", `[{"name":"v","url_env":"U","model":"m","tier":1,"max_concurrency":1}]`, map[string]string{"U": "ftp://secret-host.internal"}, "valid http"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseList(tc.json, env(tc.env))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if len(got) == 0 || got[0].URL == "" || strings.HasSuffix(got[0].URL, "/") {
					t.Fatalf("url not resolved/trimmed: %+v", got)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want containing %q", err, tc.wantErr)
			}
			if strings.Contains(err.Error(), "secret-host") || strings.Contains(err.Error(), "secret-model") {
				t.Fatalf("error leaks url_env value: %v", err)
			}
		})
	}
}

func TestParseListModelEnvResolved(t *testing.T) {
	got, err := ParseList(`[{"name":"v","url":"http://h:1","model_env":"VM","tier":1,"max_concurrency":1}]`, env(map[string]string{"VM": "served-name"}))
	if err != nil || got[0].Model != "served-name" {
		t.Fatalf("got %+v, err %v", got, err)
	}
}

func TestParseListURLEnvResolved(t *testing.T) {
	got, err := ParseList(`[{"name":"v","url_env":"U","model":"m","tier":1,"max_concurrency":1}]`, env(map[string]string{"U": "http://h:1"}))
	if err != nil || got[0].URL != "http://h:1" {
		t.Fatalf("got %+v, %v", got, err)
	}
}

func TestClassify(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	tests := []struct {
		name   string
		status int
		err    error
		want   Result
	}{
		{"200", 200, nil, OK},
		{"400", 400, nil, ClientError},
		{"404", 404, nil, ClientError},
		{"422", 422, nil, ClientError},
		{"429", 429, nil, Busy},
		{"500", 500, nil, Error},
		{"502", 502, nil, Error},
		{"503", 503, nil, Error},
		{"conn refused", 0, &net.OpError{Op: "dial", Err: errors.New("connection refused")}, Error},
		{"deadline", 0, ctx.Err(), Timeout},
		{"wrapped deadline", 0, &requestError{backend: "a", cause: context.DeadlineExceeded}, Timeout},
	}
	for _, tc := range tests {
		if got := Classify(tc.status, tc.err); got != tc.want {
			t.Errorf("%s: got %v want %v", tc.name, got, tc.want)
		}
	}
}

func TestChatRewritesModelAndKeepsFields(t *testing.T) {
	var got map[string]json.RawMessage
	var path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &got)
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"model":"upstream"}`))
	}))
	defer srv.Close()
	st, body, err := NewClient(nil).Chat(context.Background(), Backend{Name: "a", URL: srv.URL, Model: "real-model"},
		[]byte(`{"model":"gw","messages":[{"role":"user","content":"hi"}],"custom":{"x":1}}`))
	if err != nil || st != 200 || string(body) != `{"model":"upstream"}` {
		t.Fatalf("st=%d body=%s err=%v", st, body, err)
	}
	if path != "/v1/chat/completions" || string(got["model"]) != `"real-model"` || string(got["custom"]) != `{"x":1}` {
		t.Fatalf("path=%s got=%v", path, got)
	}
}

func TestChatBadBody(t *testing.T) {
	_, _, err := NewClient(nil).Chat(context.Background(), Backend{URL: "http://x"}, []byte(`[1]`))
	if !errors.Is(err, ErrBadBody) {
		t.Fatalf("err = %v", err)
	}
}

func TestChatErrorHidesAddress(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close() //nolint:errcheck // only freeing the port
	_, _, err = NewClient(nil).Chat(context.Background(), Backend{Name: "a", URL: "http://" + addr, Model: "m"}, []byte(`{}`))
	if err == nil || strings.Contains(err.Error(), addr) || strings.Contains(err.Error(), "127.0.0.1") {
		t.Fatalf("err leaks address: %v", err)
	}
	if Classify(0, err) != Error {
		t.Fatalf("classify = %v", Classify(0, err))
	}
}

func TestChatDeadlineIsTimeout(t *testing.T) {
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-block }))
	defer srv.Close()
	defer close(block)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, _, err := NewClient(nil).Chat(ctx, Backend{Name: "a", URL: srv.URL, Model: "m"}, []byte(`{}`))
	if Classify(0, err) != Timeout {
		t.Fatalf("classify(%v) = %v", err, Classify(0, err))
	}
}

func TestParseListMetricsInterval(t *testing.T) {
	ok := `[{"name":"a","url":"http://x:1","model":"m","tier":1,"max_concurrency":2,"metrics_interval":"5s"}]`
	list, err := ParseList(ok, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	if got := list[0].ScrapeInterval(time.Second); got != 5*time.Second {
		t.Fatalf("interval = %v", got)
	}
	if got := (Backend{}).ScrapeInterval(time.Second); got != time.Second {
		t.Fatalf("default = %v", got)
	}
	for _, v := range []string{`"abc"`, `"-1s"`, `"0s"`} {
		bad := `[{"name":"a","url":"http://x:1","model":"m","tier":1,"max_concurrency":2,"metrics_interval":` + v + `}]`
		if _, err := ParseList(bad, func(string) string { return "" }); err == nil {
			t.Fatalf("%s accepted", v)
		}
	}
}

func TestRequestErrorHidesURL(t *testing.T) {
	cause := errors.New("boom")
	err := RequestError("mock-a", &url.Error{Op: "Get", URL: "http://SECRET-HOST-1/metrics", Err: cause})
	if strings.Contains(err.Error(), "SECRET") || !strings.Contains(err.Error(), "mock-a") {
		t.Fatalf("error text = %q", err)
	}
	if !errors.Is(err, cause) {
		t.Fatal("cause not reachable")
	}
}
