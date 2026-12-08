// Package proxy dispatches ordered upstream candidates and returns their accounting data.
package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/observe"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/protocol/chat"
	"github.com/tsukisic/capgate/internal/protocol/ir"
	"github.com/tsukisic/capgate/internal/protocol/responses"
	"github.com/tsukisic/capgate/internal/protocol/sse"
	"github.com/tsukisic/capgate/internal/route"
)

const (
	responseHeaderTimeout     = 60 * time.Second
	streamIdleTimeout         = 120 * time.Second
	defaultFirstOutputTimeout = 45 * time.Second
	maxIdleConns              = 512
	maxIdleConnsPerHost       = 128
	idleConnTimeout           = 90 * time.Second
)

var (
	errFirstOutputTimeout = errors.New("upstream first output timeout")
	errStreamIdleTimeout  = errors.New("upstream stream idle timeout")
)

type upstreamSlots interface {
	TryAcquire(upstream string) (release func(), acquired bool)
}

// UpstreamLeaseSlots extends upstream concurrency control for distributed lease
// backends (e.g. Redis lease:up:{uid}) that bind attempt cancellation to lease
// liveness and fail closed on backend errors.
type UpstreamLeaseSlots interface {
	AcquireUpstream(ctx context.Context, upstream string) (leaseCtx context.Context, release func(), acquired bool, err error)
}

type Proxy struct {
	slots              upstreamSlots
	leaseSlots         UpstreamLeaseSlots
	attemptObserver    func(ctx context.Context, capability string, attempt call.Attempt)
	client             *http.Client
	idleTimeout        time.Duration
	firstOutputTimeout time.Duration
}

// New configures the HTTP client and the upstream slots used for every attempt.
func New(slots upstreamSlots) *Proxy {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.ResponseHeaderTimeout = responseHeaderTimeout
	transport.MaxIdleConns = maxIdleConns
	transport.MaxIdleConnsPerHost = maxIdleConnsPerHost
	transport.IdleConnTimeout = idleConnTimeout
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return &Proxy{
		slots:              slots,
		client:             client,
		idleTimeout:        streamIdleTimeout,
		firstOutputTimeout: defaultFirstOutputTimeout,
	}
}

// WithFirstOutputTimeout sets the maximum duration an SSE-reading model attempt
// may wait for its first substantive output event.
func (p *Proxy) WithFirstOutputTimeout(d time.Duration) *Proxy {
	if d > 0 {
		p.firstOutputTimeout = d
	}
	return p
}

// WithLeaseSlots configures a distributed lease-backed upstream slot limiter.
func (p *Proxy) WithLeaseSlots(slots UpstreamLeaseSlots) *Proxy {
	p.leaseSlots = slots
	return p
}

// WithAttemptObserver registers a callback invoked as soon as each upstream
// attempt finishes, before any fallback attempt begins.
func (p *Proxy) WithAttemptObserver(fn func(ctx context.Context, capability string, attempt call.Attempt)) *Proxy {
	p.attemptObserver = fn
	return p
}

func (p *Proxy) acquireUpstream(ctx context.Context, upstream string) (context.Context, func(), bool, error) {
	if p.leaseSlots != nil {
		return p.leaseSlots.AcquireUpstream(ctx, upstream)
	}
	release, acquired := p.slots.TryAcquire(upstream)
	return ctx, release, acquired, nil
}

// forwardSameProtocol copies the upstream status and body and observes usage and timing.
func (p *Proxy) forwardSameProtocol(w http.ResponseWriter, r *http.Request, c call.Call, candidate route.Candidate, body []byte, observeFrame func(sse.Frame), extractor *observe.CitationExtractor) call.Outcome {
	out, _ := p.forwardSameProtocolDetailed(w, r, c, candidate, body, observeFrame, extractor)
	return out
}

func (p *Proxy) forwardSameProtocolDetailed(w http.ResponseWriter, r *http.Request, c call.Call, candidate route.Candidate, body []byte, observeFrame func(sse.Frame), extractor *observe.CitationExtractor) (call.Outcome, bool) {
	var message string
	var upstreamErrorDelivered bool
	out := p.attemptUpstream(r, candidate, body, c.Stream, func(resp *http.Response, reader io.Reader, cancel context.CancelCauseFunc, firstOut *firstOutputTimer, a *call.Attempt) call.Status {
		writeUpstreamHeaders(w, resp)
		if resp.StatusCode < 200 || resp.StatusCode >= 300 || !c.Stream {
			return copyBody(w, reader, resp.StatusCode, a, func(data []byte, a *call.Attempt) bool {
				return observeModelBody(data, a, extractor)
			})
		}
		status, failureMessage, errorDelivered := copyStream(w, reader, cancel, firstOut, a, p.idleTimeout, observeFrame, extractor)
		message = failureMessage
		upstreamErrorDelivered = errorDelivered
		return status
	})
	if message != "" {
		out.ErrorMessage = message
	}
	out.Citations = extractor.Citations()
	return out, upstreamErrorDelivered
}

// attemptUpstream sends one HTTP request, delivers the response and records the attempt outcome.
func (p *Proxy) attemptUpstream(
	r *http.Request,
	candidate route.Candidate,
	body []byte,
	useFirstOutputTimeout bool,
	deliver func(*http.Response, io.Reader, context.CancelCauseFunc, *firstOutputTimer, *call.Attempt) call.Status,
) (out call.Outcome) {
	parentCtx := r.Context()
	a := call.Attempt{Upstream: candidate.Upstream.ID, Model: candidate.Model, Protocol: candidate.Upstream.Protocol, StartedAt: time.Now(), Status: call.StatusUpstreamError}
	attemptCtx, attemptCancel := context.WithCancelCause(parentCtx)
	defer attemptCancel(nil)
	var firstOut *firstOutputTimer
	if useFirstOutputTimeout && p.firstOutputTimeout > 0 {
		firstOut = newFirstOutputTimer(p.firstOutputTimeout, attemptCancel)
		defer firstOut.stop()
	}
	defer func() { out = finishAttempt(parentCtx, firstOut, a) }()
	req, status := newUpstreamRequest(attemptCtx, candidate, body)
	if status != "" {
		a.Status = status
		return
	}
	resp, err := p.client.Do(req)
	if err != nil {
		if parentCtx.Err() == nil && firstOut.expired() {
			a.Status = call.StatusUpstreamFirstOutputTimeout
		}
		return
	}
	defer func() { _ = resp.Body.Close() }()
	a.HTTPStatus = resp.StatusCode
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		firstOut.stop()
	}
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
		a.RetryAfter = parseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
	}
	reader := &firstByteReader{Reader: resp.Body, attempt: &a}
	a.Status = deliver(resp, reader, attemptCancel, firstOut, &a)
	return
}

func finishAttempt(parentCtx context.Context, firstOut *firstOutputTimer, a call.Attempt) call.Outcome {
	cause := context.Cause(parentCtx)
	var errMsg string
	switch {
	case errors.Is(cause, call.ErrShutdown):
		a.Status = call.StatusBrokenStream
	case errors.Is(cause, call.ErrLeaseLost):
		if a.FirstOutputAt != nil {
			a.Status = call.StatusBrokenStream
		} else {
			a.Status = call.StatusUpstreamError
		}
		errMsg = call.ErrLeaseLost.Error()
	case errors.Is(parentCtx.Err(), context.DeadlineExceeded):
		a.Status = call.StatusRequestTimeout
	case parentCtx.Err() != nil:
		a.Status = call.StatusClientCanceled
	case a.Status != call.StatusSucceeded && a.FirstOutputAt == nil && firstOut.expired():
		a.Status = call.StatusUpstreamFirstOutputTimeout
	}
	a.EndedAt = time.Now()
	return call.Outcome{ErrorMessage: errMsg, Status: a.Status, Usage: a.Usage, FirstOutputAt: a.FirstOutputAt, EndedAt: a.EndedAt, Attempts: []call.Attempt{a}}
}

func parseRetryAfter(raw string, now time.Time) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if secs, err := strconv.Atoi(raw); err == nil {
		if secs <= 0 {
			return 0
		}
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(raw); err == nil {
		if d := t.Sub(now); d > 0 {
			return d
		}
	}
	return 0
}

func newUpstreamRequest(ctx context.Context, candidate route.Candidate, body []byte) (*http.Request, call.Status) {
	path := "/chat/completions"
	switch candidate.Upstream.Protocol {
	case protocol.ProtocolResponses:
		path = "/responses"
	case protocol.ProtocolEmbedding:
		path = "/embeddings"
	case protocol.ProtocolRerank:
		path = "/rerank"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(candidate.Upstream.BaseURL, "/")+path, bytes.NewReader(body))
	if err != nil {
		return nil, call.StatusUpstreamError
	}
	req.Header.Set("Content-Type", "application/json")
	// An upstream without api_key_env, such as a self-hosted service without
	// authentication, receives no Authorization header. A configured variable
	// must hold a key.
	if env := candidate.Upstream.APIKeyEnv; env != "" {
		key := os.Getenv(env)
		if key == "" {
			return nil, call.StatusUpstreamKeyMissing
		}
		req.Header.Set("Authorization", "Bearer "+key)
	}
	return req, ""
}

func normalizedRetryAfterHeader(raw string, now time.Time) string {
	raw = strings.TrimSpace(raw)
	if parseRetryAfter(raw, now) > 0 {
		return raw
	}
	return "1"
}

func retryAfterSeconds(d time.Duration) string {
	if d <= 0 {
		return "1"
	}
	secs := max(int((d+time.Second-1)/time.Second), 1)
	return strconv.Itoa(secs)
}

func writeUpstreamHeaders(w http.ResponseWriter, resp *http.Response) {
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	if resp.StatusCode == http.StatusTooManyRequests {
		w.Header().Set("Retry-After", normalizedRetryAfterHeader(resp.Header.Get("Retry-After"), time.Now()))
	}
	w.WriteHeader(resp.StatusCode)
}

func copyBody(w http.ResponseWriter, reader io.Reader, status int, a *call.Attempt, observe func([]byte, *call.Attempt) bool) call.Status {
	data, readErr := io.ReadAll(reader)
	if status < 200 || status >= 300 {
		if _, err := w.Write(data); err != nil {
			return call.StatusClientWriteError
		}
		return call.StatusUpstreamError
	}
	// Read and decode the complete response before committing the client response.
	if readErr != nil || !observe(data, a) {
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

func observeModelBody(data []byte, a *call.Attempt, extractor *observe.CitationExtractor) bool {
	if a.Protocol == protocol.ProtocolEmbedding {
		return observeEmbedding(data, a)
	}
	if !json.Valid(data) {
		return false
	}
	decoder := newResponseObserver(a.Protocol)
	_ = decoder.DecodeResponse(data, func(ev ir.Event) {
		observeEvent(a, ev)
		extractor.Observe(ev)
	})
	return !decoder.Failed()
}

func copyStream(w http.ResponseWriter, reader io.Reader, cancel context.CancelCauseFunc, firstOut *firstOutputTimer, a *call.Attempt, timeout time.Duration, observeFrame func(sse.Frame), extractor *observe.CitationExtractor) (status call.Status, message string, upstreamErrorDelivered bool) {
	idle := newIdleTimer(cancel, timeout)
	defer idle.stop()
	lines := sse.NewLineReader(reader, idle.reset)
	decoder := newResponseObserver(a.Protocol)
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
			return classifyStreamReadFailure(err, idle, firstOut), message, false
		}
		if complete {
			var firstOutputTimedOut bool
			// Observation never interrupts forwarding: a frame the observer cannot decode is still sent to the client.
			_ = decoder.Observe(frame, func(ev ir.Event) {
				if firstOutputTimedOut {
					return
				}
				if ev.StartsOutput() && !firstOut.markOutput() {
					firstOutputTimedOut = true
					return
				}
				observeEvent(a, ev)
				extractor.Observe(ev)
				if ev.Kind == ir.EventError {
					message = ev.Text
				}
			})
			if firstOutputTimedOut {
				return call.StatusUpstreamFirstOutputTimeout, "", false
			}
			if observeFrame != nil {
				observeFrame(frame)
			}
		}
		if a.FirstOutputAt != nil {
			if err := commitResponse(w); err != nil {
				return call.StatusClientWriteError, message, false
			}
		}
		if _, err := w.Write(rawLine); err != nil {
			return call.StatusClientWriteError, message, false
		}
		if len(line) == 0 {
			if err := http.NewResponseController(w).Flush(); err != nil {
				return call.StatusClientWriteError, message, false
			}
			if decoder.Failed() {
				return call.StatusUpstreamError, message, isCommitted(w)
			}
			if decoder.Completed() {
				return call.StatusSucceeded, message, false
			}
		}
	}
	// A later error frame completes any unfinished frame for the client, so the frame tracker
	// must count it before numbering that error frame.
	if pending, ok := framer.Pending(); ok && observeFrame != nil {
		observeFrame(pending)
	}
	return classifyStreamReadFailure(readErr, idle, firstOut), message, false
}

// firstOutputTimer enforces FirstOutputTimeout on a child attempt context and
// synchronizes expiry against first substantive output arrival to eliminate races.
type firstOutputTimer struct {
	mu       sync.Mutex
	timer    *time.Timer
	stopped  bool
	timedOut bool
}

func newFirstOutputTimer(timeout time.Duration, cancel context.CancelCauseFunc) *firstOutputTimer {
	t := &firstOutputTimer{}
	t.timer = time.AfterFunc(timeout, func() {
		t.mu.Lock()
		if t.stopped {
			t.mu.Unlock()
			return
		}
		t.timedOut = true
		t.mu.Unlock()
		cancel(errFirstOutputTimeout)
	})
	return t
}

// markOutput records that the first substantive output arrived before timeout.
// It returns false if the timer already fired so the caller aborts without committing.
func (t *firstOutputTimer) markOutput() bool {
	if t == nil {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.timedOut {
		return false
	}
	if !t.stopped {
		t.stopped = true
		if t.timer != nil {
			t.timer.Stop()
		}
	}
	return true
}

func (t *firstOutputTimer) stop() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.stopped = true
	timer := t.timer
	t.mu.Unlock()
	if timer != nil {
		timer.Stop()
	}
}

func (t *firstOutputTimer) expired() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.timedOut
}

// idleTimer serializes expiry and reset so a late reset cannot revive a timed-out stream.
type idleTimer struct {
	mu       sync.Mutex
	timer    *time.Timer
	timeout  time.Duration
	stopped  bool
	timedOut bool
}

func newIdleTimer(cancel context.CancelCauseFunc, timeout time.Duration) *idleTimer {
	idle := &idleTimer{timeout: timeout}
	idle.timer = time.AfterFunc(timeout, func() {
		idle.mu.Lock()
		if idle.stopped {
			idle.mu.Unlock()
			return
		}
		idle.timedOut = true
		idle.mu.Unlock()
		cancel(errStreamIdleTimeout)
	})
	return idle
}
func (idle *idleTimer) reset() {
	idle.mu.Lock()
	defer idle.mu.Unlock()
	if !idle.timedOut && !idle.stopped {
		idle.timer.Reset(idle.timeout)
	}
}
func (idle *idleTimer) expired() bool {
	idle.mu.Lock()
	defer idle.mu.Unlock()
	return idle.timedOut
}
func (idle *idleTimer) stop() {
	idle.mu.Lock()
	idle.stopped = true
	timer := idle.timer
	idle.mu.Unlock()
	if timer != nil {
		timer.Stop()
	}
}

func newResponseObserver(proto protocol.Protocol) responseObserver {
	if proto == protocol.ProtocolResponses {
		return &responses.Observer{}
	}
	return &chat.Observer{}
}

func observeEvent(a *call.Attempt, ev ir.Event) {
	if ev.Kind == ir.EventUsage {
		a.Usage = &call.Usage{
			PromptTokens: ev.Usage.InputTokens, CompletionTokens: ev.Usage.OutputTokens, TotalTokens: ev.Usage.TotalTokens,
			CachedTokens: ev.Usage.CachedTokens, ReasoningTokens: ev.Usage.ReasoningTokens,
		}
	}
	if ev.Kind == ir.EventToolCallStart {
		a.HasToolCall = true
	}
	if ev.IsRateLimitError() {
		a.RateLimited = true
	}
	if ev.StartsOutput() && a.FirstOutputAt == nil {
		a.FirstOutputAt = new(time.Now())
	}
}

type responseObserver interface {
	Observe(sse.Frame, func(ir.Event)) error
	Completed() bool
	Failed() bool
	DecodeResponse([]byte, func(ir.Event)) error
}

type firstByteReader struct {
	io.Reader
	attempt *call.Attempt
}

func (r *firstByteReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if n > 0 && r.attempt.FirstByteAt == nil {
		r.attempt.FirstByteAt = new(time.Now())
	}
	return n, err
}
