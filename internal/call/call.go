// Package call defines the result contract shared by proxy and accounting.
package call

import (
	"errors"
	"time"
)

var ErrShutdown = errors.New("gateway shutdown")

type Call struct {
	ID         string
	Capability string
	Stream     bool
	StartedAt  time.Time
}

type Usage struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	TotalTokens      int64 `json:"total_tokens"`
}

type Attempt struct {
	Upstream    string
	Model       string
	Protocol    string
	StartedAt   time.Time
	EndedAt     time.Time
	FirstByteAt *time.Time
	HTTPStatus  int
	Status      Status
	Usage       *Usage
}

type Outcome struct {
	Status      Status
	Usage       *Usage
	FirstByteAt *time.Time
	EndedAt     time.Time
	Attempts    []Attempt
}

// Status is the terminal result shared by proxy, accounting and presentation.
type Status string

const (
	// StatusSucceeded means the complete response was delivered successfully.
	StatusSucceeded Status = "succeeded"
	// StatusClientCanceled means the client request context was canceled.
	StatusClientCanceled Status = "client_canceled"
	// StatusUpstreamError means request construction, transport, response reading or upstream HTTP status failed.
	StatusUpstreamError Status = "upstream_error"
	// StatusUpstreamKeyMissing means the configured key environment variable is empty.
	StatusUpstreamKeyMissing Status = "upstream_key_missing"
	// StatusClientWriteError means writing or flushing the client response failed.
	StatusClientWriteError Status = "client_write_error"
	// StatusSSELineTooLarge means an upstream SSE line exceeded the configured limit.
	StatusSSELineTooLarge Status = "sse_line_too_large"
	// StatusUpstreamIdleTimeout means the stream idle timer canceled the upstream request.
	StatusUpstreamIdleTimeout Status = "upstream_idle_timeout"
	// StatusBrokenStream means the stream ended or failed before a complete DONE frame.
	StatusBrokenStream Status = "broken_stream"
)

// Terminal is the single translation boundary from transport detail to ledger vocabulary.
// FirstByteAt is the output boundary used for partial-response failures.
func (a Attempt) Terminal() (status, outcome, detail string) {
	switch a.Status {
	case StatusSucceeded:
		return "ok", "ok", ""
	case StatusClientCanceled:
		return "client_canceled", "canceled", string(a.Status)
	}
	if a.FirstByteAt != nil && (a.HTTPStatus == 0 || a.HTTPStatus >= 200 && a.HTTPStatus < 300) {
		return "broken_after_output", "broken_after_output", string(a.Status)
	}
	switch a.Status {
	case StatusUpstreamIdleTimeout:
		return "upstream_failed", "timeout", string(a.Status)
	case StatusUpstreamKeyMissing:
		return "upstream_failed", "fatal_error", string(a.Status)
	}
	if a.HTTPStatus >= 400 && a.HTTPStatus < 500 && a.HTTPStatus != 429 {
		return "upstream_failed", "fatal_error", string(a.Status)
	}
	return "upstream_failed", "retryable_error", string(a.Status)
}
