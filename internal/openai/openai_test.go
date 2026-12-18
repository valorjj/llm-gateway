package openai

import (
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestValidate(t *testing.T) {
	ok := []Message{{Role: "user", Content: "hi"}}
	neg := -1
	tests := []struct {
		name string
		req  ChatRequest
		want error
	}{
		{"ok", ChatRequest{Model: "m", Messages: ok}, nil},
		{"empty messages", ChatRequest{Model: "m"}, ErrInvalid},
		{"bad role", ChatRequest{Model: "m", Messages: []Message{{Role: "robot", Content: "x"}}}, ErrInvalid},
		{"stream allowed", ChatRequest{Model: "m", Messages: ok, Stream: true}, nil},
		{"negative max_tokens", ChatRequest{Model: "m", Messages: ok, MaxTokens: &neg}, ErrInvalid},
		{"unknown model", ChatRequest{Model: "other", Messages: ok}, ErrModelNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Validate(&tt.req, "m")
			if tt.want == nil {
				if err != nil {
					t.Fatalf("unexpected: %v", err)
				}
				return
			}
			if !errors.Is(err, tt.want) {
				t.Fatalf("err = %v, want %v", err, tt.want)
			}
			other := ErrInvalid
			if tt.want == ErrInvalid {
				other = ErrModelNotFound
			}
			if errors.Is(err, other) {
				t.Fatalf("err %v must not match %v", err, other)
			}
		})
	}
}

func TestUnknownFieldsRoundTrip(t *testing.T) {
	in := `{"model":"m","messages":[{"role":"user","content":"hi","name":"bob"}],"max_tokens":5,"temperature":0.2,"top_p":0.9,"stop":["x"],"logit_bias":{"1":2}}`
	var req ChatRequest
	if err := json.Unmarshal([]byte(in), &req); err != nil {
		t.Fatal(err)
	}
	if req.Model != "m" || *req.MaxTokens != 5 || req.Messages[0].Content != "hi" {
		t.Fatalf("known fields wrong: %+v", req)
	}
	out, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	var a, b map[string]any
	if err := json.Unmarshal([]byte(in), &a); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out, &b); err != nil {
		t.Fatal(err)
	}
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	if string(ja) != string(jb) {
		t.Fatalf("round trip differs:\n in=%s\nout=%s", ja, jb)
	}
}

func TestWriteError(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteError(rec, 429, "rate_limit", "busy")
	if rec.Code != 429 || !strings.Contains(rec.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("code=%d ct=%s", rec.Code, rec.Header().Get("Content-Type"))
	}
	var body ErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Error.Message != "busy" || body.Error.Type != "rate_limit" {
		t.Fatalf("body = %+v", body)
	}
}

func TestRewriteModel(t *testing.T) {
	tests := []struct {
		name, in, want string
		wantErr        bool
	}{
		{"top-level only", `{"id":"a","model":"old","choices":[{"delta":{"content":"\"model\":\"old\""}}]}`,
			`{"id":"a","model":"new","choices":[{"delta":{"content":"\"model\":\"old\""}}]}`, false},
		{"nested model untouched", `{"choices":[{"model":"old"}],"model":"old"}`, `{"choices":[{"model":"old"}],"model":"new"}`, false},
		{"only nested", `{"choices":[{"model":"old"}]}`, `{"choices":[{"model":"old"}]}`, false},
		{"no model", `{"id":"a","choices":[]}`, `{"id":"a","choices":[]}`, false},
		{"spaces and escapes in earlier value", "{ \"id\" : \"a\\\"b\" , \"model\" : \"old\" }", "{ \"id\" : \"a\\\"b\" , \"model\" : \"new\" }", false},
		{"usage chunk", `{"model":"old","choices":[],"usage":{"total_tokens":3}}`, `{"model":"new","choices":[],"usage":{"total_tokens":3}}`, false},
		{"null model", `{"model":null}`, `{"model":null}`, false},
		{"broken", `{"model":"old"`, "", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := RewriteModel([]byte(tc.in), "new")
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v", err)
			}
			if err == nil && string(got) != tc.want {
				t.Fatalf("got %s\nwant %s", got, tc.want)
			}
		})
	}
}
