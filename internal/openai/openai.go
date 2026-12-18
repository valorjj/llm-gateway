// Package openai holds the OpenAI-compatible chat types, request validation
// and the error JSON writer shared by gateway, worker and mockllm.
package openai

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
)

var (
	// ErrInvalid marks a malformed or unsupported request (HTTP 400).
	ErrInvalid = errors.New("invalid request")
	// ErrModelNotFound marks an unknown model name (HTTP 404).
	ErrModelNotFound = errors.New("model not found")
)

// Message is one chat message. Unknown fields are preserved.
type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"` // yagni: string content only; array (multimodal) content is rejected as invalid.

	Extra map[string]json.RawMessage `json:"-"`
}

// ChatRequest is a chat completion request. Fields the gateway does not know
// are kept in Extra and written back out unchanged, so they reach the backend.
type ChatRequest struct {
	Model       string    `json:"model"`
	Messages    []Message `json:"messages"`
	MaxTokens   *int      `json:"max_tokens,omitempty"`
	Temperature *float64  `json:"temperature,omitempty"`
	Stream      bool      `json:"stream,omitempty"`

	Extra map[string]json.RawMessage `json:"-"`
}

type (
	messageAlias Message
	requestAlias ChatRequest
)

func (m *Message) UnmarshalJSON(data []byte) error {
	extra, err := splitExtra(data, (*messageAlias)(m), "role", "content")
	m.Extra = extra
	return err
}

func (m Message) MarshalJSON() ([]byte, error) {
	return joinExtra(messageAlias(m), m.Extra)
}

func (r *ChatRequest) UnmarshalJSON(data []byte) error {
	extra, err := splitExtra(data, (*requestAlias)(r), "model", "messages", "max_tokens", "temperature", "stream")
	r.Extra = extra
	return err
}

func (r ChatRequest) MarshalJSON() ([]byte, error) {
	return joinExtra(requestAlias(r), r.Extra)
}

// splitExtra decodes data into known (the alias type, no custom methods) and
// returns every key not in knownKeys.
func splitExtra(data []byte, known any, knownKeys ...string) (map[string]json.RawMessage, error) {
	if err := json.Unmarshal(data, known); err != nil {
		return nil, err
	}
	var all map[string]json.RawMessage
	if err := json.Unmarshal(data, &all); err != nil {
		return nil, err
	}
	for _, k := range knownKeys {
		delete(all, k)
	}
	if len(all) == 0 {
		return nil, nil
	}
	return all, nil
}

// joinExtra encodes known and merges extra keys that do not collide with it.
func joinExtra(known any, extra map[string]json.RawMessage) ([]byte, error) {
	b, err := json.Marshal(known)
	if err != nil || len(extra) == 0 {
		return b, err
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	for k, v := range extra {
		if _, taken := m[k]; !taken {
			m[k] = v
		}
	}
	return json.Marshal(m)
}

// ChatResponse is a non-streaming chat completion response.
type ChatResponse struct {
	ID      string   `json:"id"`
	Object  string   `json:"object"`
	Created int64    `json:"created"`
	Model   string   `json:"model"`
	Choices []Choice `json:"choices"`
	Usage   Usage    `json:"usage"`
}

// Choice is one completion alternative.
type Choice struct {
	Index        int     `json:"index"`
	Message      Message `json:"message"`
	FinishReason string  `json:"finish_reason"`
}

// Usage reports token counts.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// ErrorBody is the OpenAI error envelope.
type ErrorBody struct {
	Error ErrorDetail `json:"error"`
}

// ErrorDetail is the inner object of ErrorBody.
type ErrorDetail struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    string `json:"code,omitempty"`
}

var validRoles = []string{"system", "user", "assistant"}

// Validate checks req against the served model name. It returns an error
// wrapping ErrModelNotFound for an unknown model and ErrInvalid for anything
// else that is wrong.
func Validate(req *ChatRequest, modelName string) error {
	if req.Model != modelName {
		return fmt.Errorf("%w: %q", ErrModelNotFound, req.Model)
	}
	if len(req.Messages) == 0 {
		return fmt.Errorf("%w: messages must not be empty", ErrInvalid)
	}
	for i, m := range req.Messages {
		if !slices.Contains(validRoles, m.Role) {
			return fmt.Errorf("%w: messages[%d].role %q is not one of %v", ErrInvalid, i, m.Role, validRoles)
		}
	}
	if req.MaxTokens != nil && *req.MaxTokens <= 0 {
		return fmt.Errorf("%w: max_tokens must be positive", ErrInvalid)
	}
	return nil
}

// ChatChunk is one streamed chat.completion.chunk event. Usage is set only on
// the final usage chunk (stream_options.include_usage), whose Choices is empty.
type ChatChunk struct {
	ID      string        `json:"id"`
	Object  string        `json:"object"`
	Created int64         `json:"created"`
	Model   string        `json:"model"`
	Choices []ChunkChoice `json:"choices"`
	Usage   *Usage        `json:"usage,omitempty"`
}

// ChunkChoice is one alternative of a ChatChunk. FinishReason is null until
// the last content chunk.
type ChunkChoice struct {
	Index        int        `json:"index"`
	Delta        ChunkDelta `json:"delta"`
	FinishReason *string    `json:"finish_reason"`
}

// ChunkDelta carries the incremental message: the role chunk has only Role,
// content chunks only Content, the finish chunk neither.
type ChunkDelta struct {
	Role    string `json:"role,omitempty"`
	Content string `json:"content,omitempty"`
}

// RewriteModel replaces the value of the top-level "model" key of a JSON
// object with model, leaving every other byte untouched (a "model" string
// nested deeper is not changed). It scans the bytes without building maps, so
// it is cheap enough to run on every streamed chunk. A chunk without a
// top-level string "model" is returned as is; invalid JSON is an error.
func RewriteModel(data []byte, model string) ([]byte, error) {
	if !json.Valid(data) {
		return nil, fmt.Errorf("%w: chunk is not valid JSON", ErrInvalid)
	}
	i := skipSpace(data, 0)
	if i >= len(data) || data[i] != '{' {
		return data, nil
	}
	i = skipSpace(data, i+1)
	for i < len(data) && data[i] == '"' { // input is valid JSON, so structure is trusted
		keyEnd := skipString(data, i)
		key := data[i:keyEnd]
		i = skipSpace(data, keyEnd)      // at ':'
		valStart := skipSpace(data, i+1) // value
		valEnd := skipValue(data, valStart)
		if string(key) == `"model"` && data[valStart] == '"' {
			quoted, err := json.Marshal(model)
			if err != nil {
				return nil, fmt.Errorf("encode model: %w", err)
			}
			out := make([]byte, 0, len(data)-(valEnd-valStart)+len(quoted))
			out = append(out, data[:valStart]...)
			out = append(out, quoted...)
			return append(out, data[valEnd:]...), nil
		}
		i = skipSpace(data, valEnd)
		if i < len(data) && data[i] == ',' {
			i = skipSpace(data, i+1)
		}
	}
	return data, nil
}

func skipSpace(b []byte, i int) int {
	for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\n' || b[i] == '\r') {
		i++
	}
	return i
}

// skipString returns the index just past the string literal starting at b[i].
func skipString(b []byte, i int) int {
	for i++; i < len(b); i++ {
		switch b[i] {
		case '\\':
			i++
		case '"':
			return i + 1
		}
	}
	return len(b)
}

// skipValue returns the index just past the JSON value starting at b[i].
func skipValue(b []byte, i int) int {
	switch b[i] {
	case '"':
		return skipString(b, i)
	case '{', '[':
		depth := 0
		for ; i < len(b); i++ {
			switch b[i] {
			case '"':
				i = skipString(b, i) - 1
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1
				}
			}
		}
		return len(b)
	}
	for i < len(b) && b[i] != ',' && b[i] != '}' && b[i] != ' ' && b[i] != '\t' && b[i] != '\n' && b[i] != '\r' {
		i++
	}
	return i
}

// WriteError writes an OpenAI-style error JSON with the given HTTP status.
func WriteError(w http.ResponseWriter, status int, errType, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	// The client may be gone; nothing useful to do with a write error here.
	_ = json.NewEncoder(w).Encode(ErrorBody{Error: ErrorDetail{Message: msg, Type: errType}})
}
