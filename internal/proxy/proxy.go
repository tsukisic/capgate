// Package proxy forwards Chat Completions and returns accounting observations.
package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/protocol/chat"
	"github.com/tsukisic/gateway/internal/protocol/ir"
	"github.com/tsukisic/gateway/internal/protocol/responses"
	"github.com/tsukisic/gateway/internal/protocol/sse"
	"github.com/tsukisic/gateway/internal/route"
)

const (
	ResponseHeaderTimeout = 60 * time.Second
	StreamIdleTimeout     = 120 * time.Second
)

type Proxy struct {
	leases      UpstreamLeases
	client      *http.Client
	idleTimeout time.Duration
}

func New() *Proxy {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.ResponseHeaderTimeout = ResponseHeaderTimeout
	return &Proxy{idleTimeout: StreamIdleTimeout, client: &http.Client{
		Transport: transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}}
}

// WithUpstreamLeases installs the admission policy before serving requests.
func (p *Proxy) WithUpstreamLeases(leases UpstreamLeases) *Proxy {
	p.leases = leases
	return p
}

// Forward owns the upstream connection until the response has completed.
// The caller can persist Outcome after Forward returns, even after cancellation.
func (p *Proxy) Forward(w http.ResponseWriter, r *http.Request, c call.Call, candidate route.Candidate, body []byte, observeFrame func(sse.Frame)) call.Outcome {
	var message string
	out := p.forward(r, candidate, body, func(resp *http.Response, reader io.Reader, cancel context.CancelFunc, a *call.Attempt) call.Status {
		w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
		w.WriteHeader(resp.StatusCode)
		if resp.StatusCode < 200 || resp.StatusCode >= 300 || !c.Stream {
			return copyBody(w, reader, resp.StatusCode, a)
		}
		status, failureMessage := copyStream(w, reader, cancel, a, p.idleTimeout, observeFrame)
		message = failureMessage
		return status
	})
	out.ErrorMessage = message
	return out
}

// forward owns the shared attempt and upstream HTTP lifecycle for every protocol path.
func (p *Proxy) forward(r *http.Request, candidate route.Candidate, body []byte, deliver func(*http.Response, io.Reader, context.CancelFunc, *call.Attempt) call.Status) (out call.Outcome) {
	a := call.Attempt{Upstream: candidate.Upstream.ID, Model: candidate.Model, Protocol: candidate.Upstream.Protocol, StartedAt: time.Now(), Status: call.StatusUpstreamError}
	defer func() { out = finishAttempt(r.Context(), a) }()
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	req, status := newUpstreamRequest(ctx, candidate, body)
	if status != "" {
		a.Status = status
		return
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return
	}
	defer func() { _ = resp.Body.Close() }()
	a.HTTPStatus = resp.StatusCode
	reader := &firstByteReader{Reader: resp.Body, attempt: &a}
	a.Status = deliver(resp, reader, cancel, &a)
	return
}

func finishAttempt(ctx context.Context, a call.Attempt) call.Outcome {
	if errors.Is(context.Cause(ctx), call.ErrShutdown) {
		a.Status = call.StatusBrokenStream
	} else if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		a.Status = call.StatusRequestTimeout
	} else if ctx.Err() != nil {
		a.Status = call.StatusClientCanceled
	}
	a.EndedAt = time.Now()
	return call.Outcome{Status: a.Status, Usage: a.Usage, FirstOutputAt: a.FirstOutputAt, EndedAt: a.EndedAt, Attempts: []call.Attempt{a}}
}

func newUpstreamRequest(ctx context.Context, candidate route.Candidate, body []byte) (*http.Request, call.Status) {
	path := "/chat/completions"
	if candidate.Upstream.Protocol == protocol.ProtocolResponses {
		path = "/responses"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(candidate.Upstream.BaseURL, "/")+path, bytes.NewReader(body))
	if err != nil {
		return nil, call.StatusUpstreamError
	}
	key := os.Getenv(candidate.Upstream.APIKeyEnv)
	if key == "" {
		return nil, call.StatusUpstreamKeyMissing
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+key)
	return req, ""
}

func copyBody(w http.ResponseWriter, reader io.Reader, status int, a *call.Attempt) call.Status {
	data, readErr := io.ReadAll(reader)
	observer := newObserver(a)
	// Read and decode the complete response before committing the client response.
	_ = observer.decoder.DecodeResponse(data, observer.emit)
	if status < 200 || status >= 300 {
		if _, err := w.Write(data); err != nil {
			return call.StatusClientWriteError
		}
		return call.StatusUpstreamError
	}
	if readErr != nil || !json.Valid(data) || observer.decoder.Failed() {
		return call.StatusUpstreamError
	}
	if err := commitResponse(w); err != nil {
		return call.StatusClientWriteError
	}
	if _, err := w.Write(data); err != nil {
		return call.StatusClientWriteError
	}
	return call.StatusSucceeded
}

func copyStream(w http.ResponseWriter, reader io.Reader, cancel context.CancelFunc, a *call.Attempt, timeout time.Duration, observeFrame func(sse.Frame)) (status call.Status, message string) {
	idle := newIdleTimer(cancel, timeout)
	defer idle.stop()
	lines := sse.NewLineReader(reader, idle.reset)
	observer := newObserver(a)
	var framer sse.Framer
	var readErr error
	for {
		rawLine, err := lines.Next()
		if err != nil {
			readErr = err
			break
		}
		line := bytes.TrimSuffix(bytes.TrimSuffix(rawLine, []byte("\n")), []byte("\r"))
		frame, complete, err := framer.AddLine(rawLine)
		if err != nil {
			return call.StatusSSEFrameTooLarge, message
		}
		if complete {
			// Observation never interrupts forwarding: a frame the observer cannot decode is still sent to the client.
			_ = observer.decoder.Observe(frame, func(ev ir.Event) {
				observer.emit(ev)
				if ev.Kind == ir.EventError {
					message = ev.Text
				}
			})
			if observeFrame != nil {
				observeFrame(frame)
			}
		}
		if a.FirstOutputAt != nil {
			if err := commitResponse(w); err != nil {
				return call.StatusClientWriteError, message
			}
		}
		if _, err := w.Write(rawLine); err != nil {
			return call.StatusClientWriteError, message
		}
		if len(line) == 0 {
			if err := http.NewResponseController(w).Flush(); err != nil {
				return call.StatusClientWriteError, message
			}
			if observer.decoder.Failed() {
				return call.StatusUpstreamError, message
			}
			if observer.decoder.Completed() {
				return call.StatusSucceeded, message
			}
		}
	}
	// A later error frame completes any unfinished frame for the client, so the frame tracker
	// must count it before numbering that error frame.
	if pending, ok := framer.Pending(); ok && observeFrame != nil {
		observeFrame(pending)
	}
	if errors.Is(readErr, bufio.ErrTooLong) {
		return call.StatusSSELineTooLarge, message
	}
	if idle.expired() {
		return call.StatusUpstreamIdleTimeout, message
	}
	return call.StatusBrokenStream, message
}

// idleTimer serializes expiry and reset so a late reset cannot revive a timed-out stream.
type idleTimer struct {
	mu       sync.Mutex
	timer    *time.Timer
	timeout  time.Duration
	timedOut bool
}

func newIdleTimer(cancel context.CancelFunc, timeout time.Duration) *idleTimer {
	idle := &idleTimer{timeout: timeout}
	idle.timer = time.AfterFunc(timeout, func() {
		idle.mu.Lock()
		defer idle.mu.Unlock()
		idle.timedOut = true
		cancel()
	})
	return idle
}
func (idle *idleTimer) reset() {
	idle.mu.Lock()
	defer idle.mu.Unlock()
	if !idle.timedOut {
		idle.timer.Reset(idle.timeout)
	}
}
func (idle *idleTimer) expired() bool {
	idle.mu.Lock()
	defer idle.mu.Unlock()
	return idle.timedOut
}
func (idle *idleTimer) stop() { idle.timer.Stop() }

type observer struct {
	decoder responseObserver
	emit    func(ir.Event)
}

func newObserver(a *call.Attempt) *observer {
	o := &observer{decoder: &chat.Observer{}}
	if a.Protocol == protocol.ProtocolResponses {
		o.decoder = &responses.Observer{}
	}
	o.emit = func(e ir.Event) {
		switch e.Kind {
		case ir.EventTextDelta, ir.EventReasoningDelta, ir.EventToolCallStart:
			if a.FirstOutputAt == nil {
				now := time.Now()
				a.FirstOutputAt = &now
			}
		case ir.EventUsage:
			a.Usage = &call.Usage{PromptTokens: e.Usage.InputTokens, CompletionTokens: e.Usage.OutputTokens, TotalTokens: e.Usage.TotalTokens}
		}
	}
	return o
}

type responseObserver interface {
	Observe(sse.Frame, func(ir.Event)) error
	Completed() bool
	Failed() bool
	DecodeResponse([]byte, func(ir.Event)) error
}

func WriteError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"message": code, "type": "gateway_error", "code": code}})
}

type firstByteReader struct {
	io.Reader
	attempt *call.Attempt
}

func (r *firstByteReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if n > 0 && r.attempt.FirstByteAt == nil {
		now := time.Now()
		r.attempt.FirstByteAt = &now
	}
	return n, err
}
