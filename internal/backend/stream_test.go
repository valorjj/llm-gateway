package backend

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func streamServer(t *testing.T, h http.HandlerFunc) Backend {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return Backend{Name: "b", URL: srv.URL, Model: "served"}
}

func sse(w http.ResponseWriter, s string) {
	w.Header().Set("Content-Type", "text/event-stream")
	io.WriteString(w, s) //nolint:errcheck // test handler
}

func collect(t *testing.T, st *Stream) ([]string, error) {
	t.Helper()
	var out []string
	for {
		d, err := st.Next()
		if err != nil {
			return out, err
		}
		out = append(out, d)
	}
}

func TestChatStreamOK(t *testing.T) {
	var gotModel string
	b := streamServer(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		gotModel = string(body)
		sse(w, ": keep-alive\n\ndata: {\"a\":1}\n\nevent: x\ndata:{\"b\":2}\n\n\ndata: [DONE]\n\n")
	})
	st, status, eb, err := NewClient(nil).ChatStream(context.Background(), b, []byte(`{"model":"public","stream":true}`))
	if err != nil || st == nil || status != 200 || eb != nil {
		t.Fatalf("st=%v status=%d eb=%q err=%v", st, status, eb, err)
	}
	defer st.Close() //nolint:errcheck // test
	got, err := collect(t, st)
	if err != io.EOF {
		t.Fatalf("err = %v, want io.EOF", err)
	}
	if len(got) != 2 || got[0] != `{"a":1}` || got[1] != `{"b":2}` {
		t.Fatalf("data = %q", got)
	}
	if !strings.Contains(gotModel, `"model":"served"`) || !strings.Contains(gotModel, `"stream":true`) {
		t.Fatalf("request body = %s", gotModel)
	}
	if _, err := st.Next(); err != io.EOF {
		t.Fatalf("sticky EOF, got %v", err)
	}
}

func TestChatStreamBrokenWithoutDone(t *testing.T) {
	b := streamServer(t, func(w http.ResponseWriter, r *http.Request) { sse(w, "data: {\"a\":1}\n\n") })
	st, _, _, err := NewClient(nil).ChatStream(context.Background(), b, []byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close() //nolint:errcheck // test
	got, err := collect(t, st)
	if !errors.Is(err, ErrStreamBroken) || len(got) != 1 {
		t.Fatalf("got=%q err=%v", got, err)
	}
	if strings.Contains(err.Error(), "127.0.0.1") {
		t.Fatalf("error leaks address: %v", err)
	}
}

func TestChatStreamAbortedConnectionIsBroken(t *testing.T) {
	b := streamServer(t, func(w http.ResponseWriter, r *http.Request) {
		sse(w, "data: {\"a\":1}\n\n")
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	})
	st, _, _, err := NewClient(nil).ChatStream(context.Background(), b, []byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close() //nolint:errcheck // test
	_, err = collect(t, st)
	if !errors.Is(err, ErrStreamBroken) || strings.Contains(err.Error(), "127.0.0.1") {
		t.Fatalf("err = %v", err)
	}
}

func TestChatStreamContextCancelKeepsCause(t *testing.T) {
	started := make(chan struct{})
	b := streamServer(t, func(w http.ResponseWriter, r *http.Request) {
		sse(w, "data: {\"a\":1}\n\n")
		w.(http.Flusher).Flush()
		close(started)
		<-r.Context().Done()
	})
	ctx, cancel := context.WithCancel(context.Background())
	st, _, _, err := NewClient(nil).ChatStream(ctx, b, []byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close() //nolint:errcheck // test
	if _, err := st.Next(); err != nil {
		t.Fatal(err)
	}
	<-started
	cancel()
	_, err = st.Next()
	if !errors.Is(err, ErrStreamBroken) || !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want broken + canceled", err)
	}
}

func TestChatStreamNon2xx(t *testing.T) {
	b := streamServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
		io.WriteString(w, `{"error":"boom"}`) //nolint:errcheck // test handler
	})
	st, status, eb, err := NewClient(nil).ChatStream(context.Background(), b, []byte(`{}`))
	if err != nil || st != nil || status != 500 || string(eb) != `{"error":"boom"}` {
		t.Fatalf("st=%v status=%d eb=%q err=%v", st, status, eb, err)
	}
}

func TestChatStreamLineTooLong(t *testing.T) {
	b := streamServer(t, func(w http.ResponseWriter, r *http.Request) {
		sse(w, "data: "+strings.Repeat("x", maxStreamLine+10)+"\n\n")
	})
	st, _, _, err := NewClient(nil).ChatStream(context.Background(), b, []byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close() //nolint:errcheck // test
	if _, err := st.Next(); !errors.Is(err, ErrLineTooLong) {
		t.Fatalf("err = %v", err)
	}
}

func TestChatStreamBadBodyAndTransportError(t *testing.T) {
	c := NewClient(nil)
	if _, _, _, err := c.ChatStream(context.Background(), Backend{URL: "http://x"}, []byte(`[1]`)); !errors.Is(err, ErrBadBody) {
		t.Fatalf("err = %v", err)
	}
	b := Backend{Name: "b", URL: "http://127.0.0.1:1", Model: "m"}
	_, _, _, err := c.ChatStream(context.Background(), b, []byte(`{}`))
	if err == nil || strings.Contains(err.Error(), "127.0.0.1") {
		t.Fatalf("err = %v", err)
	}
}
