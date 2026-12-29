package proxy

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/observe"
	"github.com/tsukisic/capgate/internal/protocol/ir"
	"github.com/tsukisic/capgate/internal/protocol/sse"
	"github.com/tsukisic/capgate/internal/route"
)

// eventReader decodes upstream events and checks for the protocol completion marker.
type eventReader interface {
	Read(*sse.LineReader, func(ir.Event) error) error
}

// clientOutput writes events to the client or collects them for a complete response.
type clientOutput interface {
	Consume(ir.Event) error
	Close() error
}

type deliveryError struct{ error }

func (e deliveryError) Unwrap() error { return e.error }

// forwardCrossProtocol decodes upstream events into IR and encodes them in the client protocol.
func (p *Proxy) forwardCrossProtocol(r *http.Request, candidate route.Candidate, body []byte, source eventReader, stream bool, output clientOutput, extractor *observe.CitationExtractor) call.Outcome {
	var message string
	var upstreamFailed bool
	out := p.attemptUpstream(r, candidate, body, true, func(resp *http.Response, reader io.Reader, cancel context.CancelCauseFunc, firstOut *firstOutputTimer, a *call.Attempt) call.Status {
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			message = upstreamErrorMessage(reader, resp.StatusCode)
			return call.StatusUpstreamError
		}
		idle := newIdleTimer(cancel, p.idleTimeout)
		defer idle.stop()
		if !stream {
			reader = &boundedResponseBodyReader{reader: reader, remaining: p.effectiveMaxResponseBodyBytes()}
		}
		lines := sse.NewLineReader(reader, idle.reset)
		defer lines.Release()
		var collectedContent bool
		consume := func(ev ir.Event) error {
			if ev.StartsOutput() && !firstOut.markOutput() {
				return errFirstOutputTimeout
			}
			// The collected non-stream response is still delivered answer text.
			extractor.Observe(ev)
			if ev.Kind == ir.EventToolCallStart {
				a.HasToolCall = true
			}
			if !stream && ev.StartsOutput() {
				collectedContent = true
			} else {
				observeEvent(a, ev)
			}
			if ev.Kind == ir.EventError {
				upstreamFailed = true
				message = ev.Text
				if ev.IsRateLimitError() {
					a.RateLimited = true
				}
				return nil
			}
			if err := output.Consume(ev); err != nil {
				if errors.Is(err, errPendingBufferLimitExceeded) {
					return err
				}
				return deliveryError{err}
			}
			return nil
		}
		if err := source.Read(lines, consume); err != nil {
			if errors.Is(err, errFirstOutputTimeout) {
				return call.StatusUpstreamFirstOutputTimeout
			}
			if errors.Is(err, errPendingBufferLimitExceeded) {
				a.FirstOutputAt = nil
				a.HasToolCall = false
				return call.StatusUpstreamError
			}
			if errors.Is(err, errResponseBodyLimitExceeded) {
				return call.StatusUpstreamError
			}
			if _, ok := errors.AsType[deliveryError](err); ok {
				return call.StatusClientWriteError
			}
			if upstreamFailed {
				return call.StatusUpstreamError
			}
			return classifyStreamReadFailure(err, idle, firstOut)
		}
		if err := output.Close(); err != nil {
			if errors.Is(err, errPendingBufferLimitExceeded) {
				a.FirstOutputAt = nil
				a.HasToolCall = false
				return call.StatusUpstreamError
			}
			return call.StatusClientWriteError
		}
		if collectedContent {
			a.FirstOutputAt = new(time.Now())
		}
		return call.StatusSucceeded
	})
	if message != "" {
		out.ErrorMessage = message
	}
	out.Citations = extractor.Citations()
	return out
}

// classifyStreamReadFailure is the single classifier mapping upstream SSE read
// termination causes (line too long, frame too large, first-output timeout, idle timeout,
// broken stream) to call.Status across both same-protocol and cross-protocol streams.
func classifyStreamReadFailure(err error, idle *idleTimer, firstOut *firstOutputTimer) call.Status {
	switch {
	case errors.Is(err, bufio.ErrTooLong):
		return call.StatusSSELineTooLarge
	case errors.Is(err, sse.ErrFrameTooLarge):
		return call.StatusSSEFrameTooLarge
	case firstOut.expired():
		return call.StatusUpstreamFirstOutputTimeout
	case idle.expired():
		return call.StatusUpstreamIdleTimeout
	default:
		return call.StatusBrokenStream
	}
}

const maxErrorBodyBytes = 64 * 1024

func upstreamErrorMessage(reader io.Reader, status int) string {
	data, err := io.ReadAll(io.LimitReader(reader, maxErrorBodyBytes))
	if err == nil {
		var body struct {
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(data, &body) == nil && body.Error.Message != "" {
			return body.Error.Message
		}
	}
	return http.StatusText(status)
}
