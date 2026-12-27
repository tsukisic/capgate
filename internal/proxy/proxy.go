// Package proxy dispatches ordered upstream candidates and returns their accounting data.
package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	responseHeaderTimeout       = 60 * time.Second
	streamIdleTimeout           = 120 * time.Second
	defaultFirstOutputTimeout   = 45 * time.Second
	defaultMaxResponseBodyBytes = 32 << 20
	maxIdleConns                = 512
	maxIdleConnsPerHost         = 128
	idleConnTimeout             = 90 * time.Second
)

var (
	errFirstOutputTimeout        = errors.New("upstream first output timeout")
	errStreamIdleTimeout         = errors.New("upstream stream idle timeout")
	errResponseBodyLimitExceeded = errors.New("upstream response body limit exceeded")
	lineLF                       = []byte("\n")
	lineCR                       = []byte("\r")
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
	slots                upstreamSlots
	leaseSlots           UpstreamLeaseSlots
	attemptObserver      func(ctx context.Context, capability string, attempt call.Attempt)
	client               *http.Client
	idleTimeout          time.Duration
	firstOutputTimeout   time.Duration
	maxResponseBodyBytes int64
	maxPendingBytes      int
	writeTimeout         time.Duration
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
		slots:                slots,
		client:               client,
		idleTimeout:          streamIdleTimeout,
		firstOutputTimeout:   defaultFirstOutputTimeout,
		maxResponseBodyBytes: defaultMaxResponseBodyBytes,
		maxPendingBytes:      defaultMaxPendingBytes,
		writeTimeout:         defaultWriteTimeout,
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

// WithMaxIdleConnsPerHost configures the transport's per-host idle pool size
// while ensuring MaxIdleConns >= max(512, n*4).
func (p *Proxy) WithMaxIdleConnsPerHost(n int) *Proxy {
	if n > 0 {
		if t, ok := p.client.Transport.(*http.Transport); ok {
			t.MaxIdleConnsPerHost = n
			t.MaxIdleConns = max(maxIdleConns, n*4)
		}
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
		if a.Protocol == protocol.ProtocolEmbedding && resp.StatusCode >= 200 && resp.StatusCode < 300 && a.Model != "" {
			w.Header().Set("X-CapGate-Upstream-Model", a.Model)
		}
		writeUpstreamHeaders(w, resp)
		if resp.StatusCode < 200 || resp.StatusCode >= 300 || !c.Stream {
			return p.copyBody(w, reader, resp.StatusCode, a, func(data []byte, a *call.Attempt) bool {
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
	if isUpstreamAuthError(resp.StatusCode) {
		// Upstream 401/403 bodies are always discarded and mapped to gateway 502;
		// fail over and cool down immediately without waiting for EOF.
		firstOut.stop()
		a.Status = call.StatusUpstreamError
		return
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		firstOut.stop()
	}
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable ||
		(resp.StatusCode >= 200 && resp.StatusCode < 300) {
		if ra := resp.Header.Get("Retry-After"); ra != "" {
			a.RetryAfter = parseRetryAfter(ra, time.Now())
		}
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
	case a.Status == call.StatusClientWriteError:
		// Preserve an explicit client write/flush failure (including a write
		// deadline) even when the server also cancels the request context.
	case parentCtx.Err() != nil:
		a.Status = call.StatusClientCanceled
	case a.Status != call.StatusSucceeded && a.FirstOutputAt == nil && firstOut.expired():
		a.Status = call.StatusUpstreamFirstOutputTimeout
	}
	a.EndedAt = time.Now()
	return call.Outcome{ErrorMessage: errMsg, Status: a.Status, Usage: a.Usage, FirstOutputAt: a.FirstOutputAt, EndedAt: a.EndedAt, Attempts: []call.Attempt{a}}
}

const maxRetryAfterSeconds = int64(math.MaxInt64 / int64(time.Second))

func isASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func parseRetryAfter(raw string, now time.Time) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if isASCIIDigits(raw) {
		secs, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || secs <= 0 || secs > maxRetryAfterSeconds {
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
	if isASCIIDigits(raw) {
		secs, err := strconv.ParseInt(raw, 10, 64)
		if err == nil && secs > 0 && secs <= maxRetryAfterSeconds {
			return strconv.FormatInt(secs, 10)
		}
		return "1"
	}
	if t, err := http.ParseTime(raw); err == nil && t.Sub(now) > 0 {
		return raw
	}
	return "1"
}

func retryAfterSeconds(d time.Duration) string {
	if d <= 0 {
		return "1"
	}
	secs := int64(d / time.Second)
	if d%time.Second != 0 {
		secs++
	}
	if secs < 1 {
		secs = 1
	}
	return strconv.FormatInt(secs, 10)
}

func writeUpstreamHeaders(w http.ResponseWriter, resp *http.Response) {
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	if resp.StatusCode == http.StatusTooManyRequests {
		w.Header().Set("Retry-After", normalizedRetryAfterHeader(resp.Header.Get("Retry-After"), time.Now()))
	}
	w.WriteHeader(resp.StatusCode)
}

func (p *Proxy) effectiveMaxResponseBodyBytes() int64 {
	if p.maxResponseBodyBytes <= 0 {
		return defaultMaxResponseBodyBytes
	}
	return p.maxResponseBodyBytes
}

func (p *Proxy) copyBody(w http.ResponseWriter, reader io.Reader, status int, a *call.Attempt, observe func([]byte, *call.Attempt) bool) call.Status {
	return copyBodyLimited(w, reader, status, a, observe, p.effectiveMaxResponseBodyBytes())
}

// boundedResponseBodyReader fails with errResponseBodyLimitExceeded as soon as
// the upstream has produced more than the configured cumulative byte budget.
type boundedResponseBodyReader struct {
	reader    io.Reader
	remaining int64
}

func (r *boundedResponseBodyReader) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		var probe [1]byte
		n, err := r.reader.Read(probe[:])
		if n > 0 {
			return 0, errResponseBodyLimitExceeded
		}
		return 0, err
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.reader.Read(p)
	r.remaining -= int64(n)
	return n, err
}

func copyBodyLimited(w http.ResponseWriter, reader io.Reader, status int, a *call.Attempt, observe func([]byte, *call.Attempt) bool, maxBytes int64) call.Status {
	if status < 200 || status >= 300 {
		data, _ := io.ReadAll(io.LimitReader(reader, maxErrorBodyBytes))
		if _, err := w.Write(data); err != nil {
			if errors.Is(err, errPendingBufferLimitExceeded) {
				return call.StatusUpstreamError
			}
			return call.StatusClientWriteError
		}
		return call.StatusUpstreamError
	}
	// Read and decode the complete response before committing the client response.
	data, readErr := io.ReadAll(io.LimitReader(reader, maxBytes+1))
	if readErr != nil || int64(len(data)) > maxBytes || !observe(data, a) {
		return call.StatusUpstreamError
	}

	if err := commitResponse(w); err != nil {
		return call.StatusClientWriteError
	}
	if _, err := w.Write(data); err != nil {
		if errors.Is(err, errPendingBufferLimitExceeded) {
			return call.StatusUpstreamError
		}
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
	defer lines.Release()
	rc := http.NewResponseController(w)
	decoder := newResponseObserver(a.Protocol)
	var framer sse.Framer
	var readErr error
	var lastEndedLF bool
	for {
		rawLine, err := lines.Next()
		if err != nil {
			readErr = err
			break
		}
		line := bytes.TrimSuffix(bytes.TrimSuffix(rawLine, lineLF), lineCR)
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
			if errors.Is(err, errPendingBufferLimitExceeded) {
				if !isCommitted(w) {
					a.FirstOutputAt = nil
				}
				return call.StatusUpstreamError, message, false
			}
			return call.StatusClientWriteError, message, false
		}
		lastEndedLF = len(rawLine) > 0 && rawLine[len(rawLine)-1] == '\n'
		if len(line) == 0 {
			if err := rc.Flush(); err != nil {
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
	// If the upstream closed immediately after an error data line without the trailing
	// blank delimiter, inspect only error events on the pending frame (never promoting
	// uncommitted non-error frames to FirstOutputAt/HasToolCall) before appending any
	// gateway error frame.
	if pending, ok := framer.Pending(); ok {
		if observeFrame != nil {
			observeFrame(pending)
		}
		var errMsg string
		var rateLimited bool
		_ = decoder.Observe(pending, func(ev ir.Event) {
			if ev.Kind == ir.EventError {
				errMsg = ev.Text
				if ev.IsRateLimitError() {
					rateLimited = true
				}
			}
		})
		if decoder.Failed() {
			if errMsg != "" {
				message = errMsg
			}
			if rateLimited {
				a.RateLimited = true
			}
			if isCommitted(w) {
				sep := "\n\n"
				if lastEndedLF {
					sep = "\n"
				}
				if _, err := io.WriteString(w, sep); err != nil {
					return call.StatusClientWriteError, message, false
				}
				if err := rc.Flush(); err != nil {
					return call.StatusClientWriteError, message, false
				}
				return call.StatusUpstreamError, message, true
			}
			return call.StatusUpstreamError, message, false
		}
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
// Per-line activity is recorded in a lock-free atomic timestamp; the timer callback
// lazily re-arms itself for the remaining idle window, avoiding a global timer-heap
// Reset on every streamed SSE line.
type idleTimer struct {
	mu               sync.Mutex
	timer            *time.Timer
	timeout          time.Duration
	start            time.Time
	lastActivityNano atomic.Int64
	stopped          bool
	timedOut         bool
}

func newIdleTimer(cancel context.CancelCauseFunc, timeout time.Duration) *idleTimer {
	idle := &idleTimer{timeout: timeout, start: time.Now()}
	idle.mu.Lock()
	idle.timer = time.AfterFunc(timeout, func() {
		idle.mu.Lock()
		if idle.stopped {
			idle.mu.Unlock()
			return
		}
		elapsed := max(time.Since(idle.start)-time.Duration(idle.lastActivityNano.Load()), 0)
		if remaining := idle.timeout - elapsed; remaining > 0 {
			idle.timer.Reset(remaining)
			idle.mu.Unlock()
			return
		}
		idle.timedOut = true
		idle.mu.Unlock()
		cancel(errStreamIdleTimeout)
	})
	idle.mu.Unlock()
	return idle
}
func (idle *idleTimer) reset() {
	idle.lastActivityNano.Store(int64(time.Since(idle.start)))
}
func (idle *idleTimer) expired() bool {
	idle.mu.Lock()
	defer idle.mu.Unlock()
	return idle.timedOut
}
func (idle *idleTimer) stop() {
	idle.mu.Lock()
	idle.stopped = true
	idle.timer.Stop()
	idle.mu.Unlock()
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
