package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/valorjj/llm-gateway/internal/openai"
	"github.com/valorjj/llm-gateway/internal/queue"
	"github.com/valorjj/llm-gateway/internal/redistest"
	"github.com/valorjj/llm-gateway/internal/reply"
)

func streamBody() string {
	return `{"model":"` + testModel + `","stream":true,"messages":[{"role":"user","content":"hi"}]}`
}

func chunkJSON(s string) string {
	return `{"id":"c1","object":"chat.completion.chunk","model":"backend-model","choices":[{"index":0,"delta":{"content":"` + s + `"}}]}`
}

// sclient is one streaming client: the request runs in a goroutine and the
// response arrives once the gateway has written its headers.
type sclient struct {
	t      *testing.T
	e      *env
	job    queue.Job
	cancel context.CancelFunc
	respc  chan *http.Response
	resp   *http.Response
	br     *bufio.Reader
}

func (e *env) startStream(t *testing.T) *sclient {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := &sclient{t: t, e: e, cancel: cancel, respc: make(chan *http.Response, 1)}
	req, _ := http.NewRequestWithContext(ctx, "POST", e.srv.URL+"/v1/chat/completions", strings.NewReader(streamBody()))
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			c.respc <- nil
			return
		}
		c.respc <- resp
	}()
	rctx, rcancel := context.WithTimeout(ctx, 3*time.Second)
	defer rcancel()
	d, err := e.q.Read(rctx, "w", 2*time.Second)
	if err != nil || d == nil {
		t.Fatalf("job not queued: %v", err)
	}
	c.job = d.Job
	return c
}

func (c *sclient) push(r reply.Reply) {
	c.t.Helper()
	r.ID = c.job.ID
	if r.Kind == reply.KindFull {
		if err := reply.Push(context.Background(), c.e.rdb, c.e.prefix, c.job.ReplyTo, r, time.Minute); err != nil {
			c.t.Fatal(err)
		}
		return
	}
	if err := reply.PushChunk(context.Background(), c.e.rdb, c.e.prefix, c.job.ReplyTo, r, time.Minute); err != nil {
		c.t.Fatal(err)
	}
}

func (c *sclient) chunk(seq, epoch int64, s string) {
	c.push(reply.Reply{Kind: reply.KindChunk, Seq: seq, Epoch: epoch, Chunk: chunkJSON(s), Backend: "mock-a", Attempts: 1})
}

// header waits for the response headers.
func (c *sclient) header() *http.Response {
	c.t.Helper()
	select {
	case resp := <-c.respc:
		if resp == nil {
			c.t.Fatal("request failed")
		}
		c.resp = resp
		c.br = bufio.NewReader(resp.Body)
		c.t.Cleanup(func() { resp.Body.Close() })
		return resp
	case <-time.After(3 * time.Second):
		c.t.Fatal("no response headers")
	}
	return nil
}

// event reads the next SSE event's data; "" with ok=false at end of body.
func (c *sclient) event() (string, bool) {
	c.t.Helper()
	if c.br == nil {
		c.header()
	}
	done := make(chan struct{})
	var data string
	var ok bool
	go func() {
		defer close(done)
		for {
			line, err := c.br.ReadString('\n')
			if err != nil {
				return
			}
			line = strings.TrimRight(line, "\r\n")
			if strings.HasPrefix(line, "data: ") {
				data, ok = strings.TrimPrefix(line, "data: "), true
				// consume the blank separator
				_, _ = c.br.ReadString('\n')
				return
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		c.t.Fatal("timed out waiting for an event (not flushed?)")
	}
	return data, ok
}

func (c *sclient) content(data string) string {
	c.t.Helper()
	var m struct {
		Model   string `json:"model"`
		Choices []struct {
			Delta struct {
				Content string `json:"content"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if err := json.Unmarshal([]byte(data), &m); err != nil {
		c.t.Fatalf("event %q: %v", data, err)
	}
	if m.Model != testModel {
		c.t.Fatalf("model = %q, want %q", m.Model, testModel)
	}
	return m.Choices[0].Delta.Content
}

func (c *sclient) wantEOF() {
	c.t.Helper()
	if d, ok := c.event(); ok {
		c.t.Fatalf("expected end of body, got event %q", d)
	}
}

func (e *env) cancelExists(id string) bool {
	n, _ := e.rdb.Exists(context.Background(), e.prefix+"cancel:"+id).Result()
	return n > 0
}

func (c *sclient) wantCancelKey() {
	c.t.Helper()
	redistest.Eventually(c.t, func() bool { return c.e.cancelExists(c.job.ID) }, 3*time.Second)
	ttl, err := c.e.rdb.TTL(context.Background(), c.e.prefix+"cancel:"+c.job.ID).Result()
	if err != nil || ttl <= 0 || ttl > c.e.g.cfg.RequestTimeout+c.e.g.cfg.StreamMaxDuration {
		c.t.Fatalf("cancel key ttl = %v, err %v", ttl, err)
	}
}

func (c *sclient) wantNoCancelKey() {
	c.t.Helper()
	// The cancel runs in a defer after the last write: wait for the handler to
	// finish before checking that it did not set the key.
	redistest.Eventually(c.t, func() bool { return metric(c.t, c.e.reg, "llmgw_gateway_inflight", nil) == 0 }, 3*time.Second)
	if c.e.cancelExists(c.job.ID) {
		c.t.Fatal("cancel key must not be set")
	}
}

func shortStream(c *Config) {
	c.StreamIdleTimeout = 200 * time.Millisecond
	c.StreamMaxDuration = 5 * time.Second
}

func TestStreamOK(t *testing.T) {
	e := newEnv(t, true, shortStream)
	c := e.startStream(t)
	if !c.job.Stream || c.job.Version != queue.JobVersion {
		t.Fatalf("job: stream=%v version=%d", c.job.Stream, c.job.Version)
	}
	c.chunk(0, 1, "a")
	resp := c.header()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content-type %q", ct)
	}
	if resp.Header.Get("X-LLMGW-Backend") != "mock-a" || resp.Header.Get("X-LLMGW-Attempts") != "1" || resp.Header.Get("Cache-Control") != "no-cache" {
		t.Fatalf("headers: %v", resp.Header)
	}
	// Each chunk must reach the client before the next is pushed (Flush).
	d, _ := c.event()
	if got := c.content(d); got != "a" {
		t.Fatalf("chunk 0 = %q", got)
	}
	c.chunk(1, 1, "b")
	d, _ = c.event()
	if got := c.content(d); got != "b" {
		t.Fatalf("chunk 1 = %q", got)
	}
	c.chunk(2, 1, "c")
	d, _ = c.event()
	if got := c.content(d); got != "c" {
		t.Fatalf("chunk 2 = %q", got)
	}
	c.push(reply.Reply{Kind: reply.KindEnd, Seq: 3, Epoch: 1})
	if d, _ = c.event(); d != "[DONE]" {
		t.Fatalf("want [DONE], got %q", d)
	}
	c.wantEOF()
	c.wantNoCancelKey()
	if v := metric(t, e.reg, "llmgw_gateway_streams_total", map[string]string{"result": "done"}); v != 1 {
		t.Fatalf("streams_total{done} = %v", v)
	}
	if v := metric(t, e.reg, "llmgw_gateway_stream_chunks_total", nil); v != 3 {
		t.Fatalf("chunks_total = %v", v)
	}
	if v := metric(t, e.reg, "llmgw_gateway_stream_ttft_seconds", nil); v != 1 {
		t.Fatalf("ttft samples = %v", v)
	}
}

func TestStreamFirstMessageIsFullResponse(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		typ    string
	}{
		{429, `{"error":{"message":"busy","type":"rate_limit"}}`, "rate_limit"},
		{502, `{"error":{"message":"bad","type":"upstream_unavailable"}}`, "upstream_unavailable"},
	} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			e := newEnv(t, true, shortStream)
			c := e.startStream(t)
			c.push(reply.Reply{Status: tc.status, Body: []byte(tc.body), Backend: "mock-a", Attempts: 2})
			resp := c.header()
			b := make([]byte, 512)
			n, _ := c.br.Read(b)
			if resp.StatusCode != tc.status || errType(t, b[:n]) != tc.typ {
				t.Fatalf("got %d %s", resp.StatusCode, b[:n])
			}
			if !strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
				t.Fatalf("content-type %q", resp.Header.Get("Content-Type"))
			}
			c.wantNoCancelKey()
		})
	}
}

func TestStreamAbortAfterFirstChunk(t *testing.T) {
	e := newEnv(t, true, shortStream)
	c := e.startStream(t)
	c.chunk(0, 1, "a")
	c.event()
	errJSON := `{"error":{"message":"backend broke","type":"upstream_error","code":"stream_interrupted"}}`
	c.push(reply.Reply{Kind: reply.KindAbort, Seq: 1, Epoch: 1, Chunk: errJSON})
	d, ok := c.event()
	if !ok || d != errJSON {
		t.Fatalf("want error line, got %q", d)
	}
	c.wantEOF() // closed without [DONE]
	c.wantNoCancelKey()
	if v := metric(t, e.reg, "llmgw_gateway_streams_total", map[string]string{"result": "upstream_error"}); v != 1 {
		t.Fatalf("streams_total{upstream_error} = %v", v)
	}
}

func TestStreamGapWritesDefaultErrorAndCancels(t *testing.T) {
	e := newEnv(t, true, shortStream)
	c := e.startStream(t)
	c.chunk(0, 1, "a")
	c.event()
	c.chunk(2, 1, "c") // seq 1 is missing
	d, ok := c.event()
	var eb openai.ErrorBody
	if !ok || json.Unmarshal([]byte(d), &eb) != nil || eb.Error.Code != "stream_interrupted" || eb.Error.Type != "upstream_error" {
		t.Fatalf("want default stream_interrupted line, got %q", d)
	}
	c.wantEOF()
	c.wantCancelKey() // no terminal message arrived
}

func TestStreamIdleTimeout(t *testing.T) {
	e := newEnv(t, true, shortStream)
	c := e.startStream(t)
	c.chunk(0, 1, "a")
	c.event()
	d, ok := c.event() // nothing more is pushed
	var eb openai.ErrorBody
	if !ok || json.Unmarshal([]byte(d), &eb) != nil || eb.Error.Code != "stream_idle_timeout" {
		t.Fatalf("want idle error line, got %q", d)
	}
	c.wantEOF()
	c.wantCancelKey()
	if v := metric(t, e.reg, "llmgw_gateway_streams_total", map[string]string{"result": "idle_timeout"}); v != 1 {
		t.Fatalf("streams_total{idle_timeout} = %v", v)
	}
}

func TestStreamMaxDuration(t *testing.T) {
	e := newEnv(t, true, func(c *Config) {
		c.StreamIdleTimeout = 5 * time.Second
		c.StreamMaxDuration = 100 * time.Millisecond
	})
	e.g.streamGrace = 0
	c := e.startStream(t)
	c.chunk(0, 1, "a")
	c.event()
	d, ok := c.event()
	var eb openai.ErrorBody
	if !ok || json.Unmarshal([]byte(d), &eb) != nil || eb.Error.Code != "stream_timeout" {
		t.Fatalf("want stream_timeout line, got %q", d)
	}
	c.wantEOF()
	c.wantCancelKey()
	if v := metric(t, e.reg, "llmgw_gateway_streams_total", map[string]string{"result": "timeout"}); v != 1 {
		t.Fatalf("streams_total{timeout} = %v", v)
	}
}

func TestStreamClientDisconnectSetsCancel(t *testing.T) {
	e := newEnv(t, true, shortStream)
	c := e.startStream(t)
	c.chunk(0, 1, "a")
	c.event()
	c.cancel()
	c.wantCancelKey()
	redistest.Eventually(t, func() bool {
		return metric(t, e.reg, "llmgw_gateway_streams_total", map[string]string{"result": "client_cancel"}) == 1
	}, 3*time.Second)
}

func TestStreamClientDisconnectBeforeFirstChunkSetsCancel(t *testing.T) {
	e := newEnv(t, true, shortStream)
	c := e.startStream(t)
	c.cancel()
	c.wantCancelKey()
}

func TestNonStreamClientDisconnectSetsCancel(t *testing.T) {
	e := newEnv(t, true)
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "POST", e.srv.URL+"/v1/chat/completions", strings.NewReader(chatBody("hi")))
	go func() {
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
		}
	}()
	d, err := e.q.Read(context.Background(), "w", 2*time.Second)
	if err != nil || d == nil {
		t.Fatalf("job not queued: %v", err)
	}
	cancel()
	c := &sclient{t: t, e: e, job: d.Job}
	c.wantCancelKey()
}

func TestTimeoutSetsCancel(t *testing.T) {
	for _, stream := range []bool{false, true} {
		e := newEnv(t, true, func(c *Config) { c.RequestTimeout = 300 * time.Millisecond })
		body := chatBody("hi")
		if stream {
			body = streamBody()
		}
		resp, _ := e.post(body, nil)
		if resp.StatusCode != 504 {
			t.Fatalf("stream=%v status %d", stream, resp.StatusCode)
		}
		d, err := e.q.Read(context.Background(), "w", time.Second)
		if err != nil || d == nil {
			t.Fatal("job not queued")
		}
		(&sclient{t: t, e: e, job: d.Job}).wantCancelKey()
	}
}

func TestStreamDropsDuplicatesAndOldEpochAcceptsHigherAbort(t *testing.T) {
	e := newEnv(t, true, shortStream)
	c := e.startStream(t)
	c.chunk(0, 2, "a")
	c.chunk(0, 2, "DUP")  // duplicate seq
	c.chunk(1, 1, "OLD")  // older worker
	c.chunk(5, 3, "HIGH") // newer epoch, not an abort: dropped
	c.chunk(1, 2, "b")
	var got []string
	for i := 0; i < 2; i++ {
		d, _ := c.event()
		got = append(got, c.content(d))
	}
	if got[0] != "a" || got[1] != "b" {
		t.Fatalf("chunks = %v", got)
	}
	errJSON := `{"error":{"message":"taken over","type":"upstream_error","code":"stream_interrupted"}}`
	c.push(reply.Reply{Kind: reply.KindAbort, Seq: 2, Epoch: 3, Chunk: errJSON})
	if d, _ := c.event(); d != errJSON {
		t.Fatalf("want higher-epoch abort line, got %q", d)
	}
	c.wantEOF()
	c.wantNoCancelKey()
}

func TestStreamOldWorkerFullOKResponse(t *testing.T) {
	e := newEnv(t, true, shortStream)
	c := e.startStream(t)
	c.push(reply.Reply{Status: 200, Body: []byte(`{"id":"x"}`), Backend: "mock-a", Attempts: 1})
	resp := c.header()
	if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("status %d ct %q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
}
