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
		{"stream", ChatRequest{Model: "m", Messages: ok, Stream: true}, ErrInvalid},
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
