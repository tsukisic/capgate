package proxy

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/protocol/ir"
	"github.com/tsukisic/gateway/internal/protocol/sse"
	"github.com/tsukisic/gateway/internal/route"
)

// EventReader owns upstream protocol framing, decoding and completion semantics.
type EventReader interface {
	Read(*sse.LineReader, func(ir.Event) error) error
}

// ClientOutput owns client protocol encoding, streaming/collection and HTTP errors.
type ClientOutput interface {
	Consume(ir.Event) error
	Close() error
	WriteError(int, string, string)
	// Fail reports a failed upstream read. Before any client bytes are written it sends an error response;
	// after streaming has started the client keeps the partial stream (0.3.0 adds error frames).
	Fail(code, message string)
}

type deliveryError struct{ error }

// ForwardCross connects an upstream event reader to a client output through IR.
func (p *Proxy) ForwardCross(r *http.Request, candidate route.Candidate, body []byte, source EventReader, output ClientOutput) call.Outcome {
	return p.forward(r, candidate, body, output.WriteError, func(resp *http.Response, reader io.Reader, cancel context.CancelFunc, a *call.Attempt) call.Status {
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			output.WriteError(resp.StatusCode, "upstream_error", upstreamErrorMessage(reader, resp.StatusCode))
			return call.StatusUpstreamError
		}
		idle := newIdleTimer(cancel)
		defer idle.stop()
		lines := sse.NewLineReader(reader, idle.reset)
		observer := newObserver(a)
		// Pending events remain private until effective content is observed.
		// After that boundary, Consume delivers every event immediately.
		var pending []ir.Event
		consume := func(ev ir.Event) error {
			observer.emit(ev)
			pending = append(pending, ev)
			if a.FirstOutputAt == nil {
				return nil
			}
			for _, buffered := range pending {
				if err := output.Consume(buffered); err != nil {
					return deliveryError{err}
				}
			}
			pending = nil
			return nil
		}
		if err := source.Read(lines, consume); err != nil {
			var failedWrite deliveryError
			if errors.As(err, &failedWrite) {
				return call.StatusClientWriteError
			}
			status := readFailure(err, idle)
			output.Fail("upstream_error", string(status))
			return status
		}
		for _, ev := range pending {
			if err := output.Consume(ev); err != nil {
				return call.StatusClientWriteError
			}
		}
		if err := output.Close(); err != nil {
			return call.StatusClientWriteError
		}
		return call.StatusSucceeded
	})
}

// readFailure names why reading the upstream event stream stopped early.
func readFailure(err error, idle *idleTimer) call.Status {
	switch {
	case errors.Is(err, bufio.ErrTooLong):
		return call.StatusSSELineTooLarge
	case errors.Is(err, sse.ErrFrameTooLarge):
		return call.StatusSSEFrameTooLarge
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
