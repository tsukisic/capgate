// Package call defines the result contract shared by proxy and accounting.
package call

import (
	"errors"
	"net/http"
	"time"

	"github.com/tsukisic/capgate/internal/protocol"
)

var (
	ErrShutdown  = errors.New("gateway shutdown")
	ErrLeaseLost = errors.New("lease lost")
)

type Call struct {
	Protocol       protocol.Protocol
	ID             string
	ToolCallID     string
	Capability     string
	Stream         bool
	ReservedAmount int64
	StartedAt      time.Time
}

type Usage struct {
	PromptTokens     int64  `json:"prompt_tokens"`
	CompletionTokens int64  `json:"completion_tokens"`
	TotalTokens      int64  `json:"total_tokens"`
	CachedTokens     *int64 `json:"cached_tokens,omitempty"`
	ReasoningTokens  *int64 `json:"reasoning_tokens,omitempty"`
}

// Valid reports whether u is non-nil and every reported token counter is non-negative.
func (u *Usage) Valid() bool {
	if u == nil {
		return false
	}
	if u.PromptTokens < 0 || u.CompletionTokens < 0 || u.TotalTokens < 0 {
		return false
	}
	if u.CachedTokens != nil && *u.CachedTokens < 0 {
		return false
	}
	if u.ReasoningTokens != nil && *u.ReasoningTokens < 0 {
		return false
	}
	return true
}

type Attempt struct {
	Upstream  string
	Model     string
	Protocol  protocol.Protocol
	StartedAt time.Time
	EndedAt   time.Time
	// FirstByteAt observes the first upstream response body byte.
	FirstByteAt *time.Time
	// FirstOutputAt observes the first decoded text, reasoning or tool-call start.
	FirstOutputAt *time.Time
	HTTPStatus    int
	// RetryAfter carries an upstream Retry-After hint (e.g. on 429) for routing cooldown.
	RetryAfter time.Duration
	// RateLimited records that an HTTP 200 stream/body carried an upstream rate_limit error.
	RateLimited bool
	// HasToolCall records whether the decoded response emitted EventToolCallStart.
	HasToolCall bool
	Status      Status
	Usage       *Usage
}

// Citation is a structured kb:// reference extracted from delivered answer text.
// URI carries no fragment; Chunk is the optional zero-based chunk index.
type Citation struct {
	URI   string  `json:"uri"`
	Chunk *uint32 `json:"chunk,omitempty"`
}

type Outcome struct {
	// ErrorMessage preserves upstream errors or request construction details for final delivery.
	ErrorMessage  string
	Status        Status
	Usage         *Usage
	FirstOutputAt *time.Time
	EndedAt       time.Time
	Attempts      []Attempt
	// Rerouted reports that the winning/delivered candidate differed from index 0
	// of this request's planned candidate list (covering slot-full skips and
	// pre-commit failover switches; decoupled from affinity StoodIn).
	Rerouted bool
	// Citations holds the kb:// references of the delivered candidate only; a
	// failing candidate's extractor is discarded with that candidate.
	Citations []Citation
}

// Status describes request preparation and transport results.
type Status string

const (
	// StatusSucceeded means the complete response was delivered successfully.
	StatusSucceeded Status = "succeeded"
	// StatusRejected means the validated request could not be built for a candidate.
	StatusRejected Status = "rejected"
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
	// StatusSSEFrameTooLarge means the data lines of one upstream SSE frame together exceeded the configured limit.
	StatusSSEFrameTooLarge Status = "sse_frame_too_large"
	// StatusUpstreamIdleTimeout means the stream idle timer canceled the upstream request.
	StatusUpstreamIdleTimeout Status = "upstream_idle_timeout"
	// StatusUpstreamFirstOutputTimeout means the upstream emitted no effective output before first_output_timeout expired.
	StatusUpstreamFirstOutputTimeout Status = "upstream_first_output_timeout"
	// StatusRequestTimeout means the overall request deadline expired.
	StatusRequestTimeout Status = "request_timeout"
	// StatusGatewayShutdown means shutdown canceled the request before its first attempt.
	StatusGatewayShutdown Status = "gateway_shutdown"
	// StatusBrokenStream means the stream ended or failed before a complete DONE frame.
	StatusBrokenStream Status = "broken_stream"
)

// RequestStatus is the persisted request lifecycle vocabulary.
type RequestStatus string

const (
	RequestAdmitting         RequestStatus = "admitting"
	RequestRunning           RequestStatus = "running"
	RequestOK                RequestStatus = "ok"
	RequestRejected          RequestStatus = "rejected"
	RequestUpstreamFailed    RequestStatus = "upstream_failed"
	RequestBrokenAfterOutput RequestStatus = "broken_after_output"
	RequestClientCanceled    RequestStatus = "client_canceled"
	RequestAbandoned         RequestStatus = "abandoned"
)

// AttemptOutcome is the persisted result of one upstream attempt.
type AttemptOutcome string

const (
	AttemptOK                AttemptOutcome = "ok"
	AttemptRetryableError    AttemptOutcome = "retryable_error"
	AttemptFatalError        AttemptOutcome = "fatal_error"
	AttemptTimeout           AttemptOutcome = "timeout"
	AttemptBrokenAfterOutput AttemptOutcome = "broken_after_output"
	AttemptCanceled          AttemptOutcome = "canceled"
)

var nonRetryableStatuses = map[Status]bool{
	StatusSucceeded:        true,
	StatusRejected:         true,
	StatusClientCanceled:   true,
	StatusClientWriteError: true,
	StatusRequestTimeout:   true,
}

func (a Attempt) isHTTP2xxOrUnset() bool {
	return a.HTTPStatus == 0 || (a.HTTPStatus >= 200 && a.HTTPStatus < 300)
}

// Terminal is the single translation boundary from transport detail to ledger vocabulary.
// FirstOutputAt is the output boundary used for partial-response failures.
func (a Attempt) Terminal() (status RequestStatus, outcome AttemptOutcome, detail string) {
	switch {
	case a.Status == StatusSucceeded:
		return RequestOK, AttemptOK, ""
	case a.Status == StatusClientCanceled:
		return RequestClientCanceled, AttemptCanceled, string(a.Status)
	case a.FirstOutputAt != nil && a.isHTTP2xxOrUnset():
		return RequestBrokenAfterOutput, AttemptBrokenAfterOutput, string(a.Status)
	case a.Retryable():
		return RequestUpstreamFailed, AttemptRetryableError, string(a.Status)
	case a.Status == StatusRequestTimeout:
		return RequestUpstreamFailed, AttemptTimeout, string(a.Status)
	default:
		return RequestUpstreamFailed, AttemptFatalError, string(a.Status)
	}
}

// RequestStatus maps the last transport attempt or the result before dispatch.
func (o Outcome) RequestStatus() RequestStatus {
	if o.Status == StatusRejected {
		return RequestRejected
	}
	if len(o.Attempts) > 0 {
		status, _, _ := o.Attempts[len(o.Attempts)-1].Terminal()
		return status
	}
	if o.Status == StatusClientCanceled {
		return RequestClientCanceled
	}
	return RequestUpstreamFailed
}

// Retryable is the shared classification for candidate switching and persistence.
func (a Attempt) Retryable() bool {
	if a.FirstOutputAt != nil || nonRetryableStatuses[a.Status] {
		return false
	}
	if !a.isHTTP2xxOrUnset() {
		switch a.HTTPStatus {
		case http.StatusUnauthorized, http.StatusForbidden, http.StatusRequestTimeout, http.StatusTooManyRequests:
			return true
		default:
			return a.HTTPStatus >= 500
		}
	}
	return true
}
