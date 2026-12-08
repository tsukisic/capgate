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
	responseHeaderTimeout = 60 * time.Second
	streamIdleTimeout     = 120 * time.Second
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
	slots           upstreamSlots
	leaseSlots      UpstreamLeaseSlots
	attemptObserver func(ctx context.Context, capability string, attempt call.Attempt)
	client          *http.Client
	idleTimeout     time.Duration
}

// New configures the HTTP client and the upstream slots used for every attempt.
func New(slots upstreamSlots) *Proxy {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.ResponseHeaderTimeout = responseHeaderTimeout
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return &Proxy{slots: slots, client: client, idleTimeout: streamIdleTimeout}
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
	var message string
	out := p.attemptUpstream(r, candidate, body, func(resp *http.Response, reader io.Reader, cancel context.CancelFunc, a *call.Attempt) call.Status {
		writeUpstreamHeaders(w, resp, c.Protocol == protocol.ProtocolEmbedding)
		if resp.StatusCode < 200 || resp.StatusCode >= 300 || !c.Stream {
			return copyBody(w, reader, resp.StatusCode, a, func(data []byte, a *call.Attempt) bool {
				return observeModelBody(data, a, extractor)
			})
		}
		status, failureMessage := copyStream(w, reader, cancel, a, p.idleTimeout, observeFrame, extractor)
		message = failureMessage
		return status
	})
	if message != "" {
		out.ErrorMessage = message
	}
	out.Citations = extractor.Citations()
	return out
}

// attemptUpstream sends one HTTP request, delivers the response and records the attempt outcome.
func (p *Proxy) attemptUpstream(r *http.Request, candidate route.Candidate, body []byte, deliver func(*http.Response, io.Reader, context.CancelFunc, *call.Attempt) call.Status) (out call.Outcome) {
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
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
		a.RetryAfter = parseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
	}
	reader := &firstByteReader{Reader: resp.Body, attempt: &a}
	a.Status = deliver(resp, reader, cancel, &a)
	return
}

func finishAttempt(ctx context.Context, a call.Attempt) call.Outcome {
	cause := context.Cause(ctx)
	var errMsg string
	if errors.Is(cause, call.ErrShutdown) {
		a.Status = call.StatusBrokenStream
	} else if errors.Is(cause, call.ErrLeaseLost) {
		if a.FirstOutputAt != nil {
			a.Status = call.StatusBrokenStream
		} else {
			a.Status = call.StatusUpstreamError
		}
		errMsg = call.ErrLeaseLost.Error()
	} else if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		a.Status = call.StatusRequestTimeout
	} else if ctx.Err() != nil {
		a.Status = call.StatusClientCanceled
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

func writeUpstreamHeaders(w http.ResponseWriter, resp *http.Response, forwardRetryAfter bool) {
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	if delay := resp.Header.Get("Retry-After"); forwardRetryAfter && resp.StatusCode == http.StatusTooManyRequests && delay != "" {
		w.Header().Set("Retry-After", delay)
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

func copyStream(w http.ResponseWriter, reader io.Reader, cancel context.CancelFunc, a *call.Attempt, timeout time.Duration, observeFrame func(sse.Frame), extractor *observe.CitationExtractor) (status call.Status, message string) {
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
			return classifyStreamReadFailure(err, idle), message
		}
		if complete {
			// Observation never interrupts forwarding: a frame the observer cannot decode is still sent to the client.
			_ = decoder.Observe(frame, func(ev ir.Event) {
				observeEvent(a, ev)
				extractor.Observe(ev)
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
			if decoder.Failed() {
				return call.StatusUpstreamError, message
			}
			if decoder.Completed() {
				return call.StatusSucceeded, message
			}
		}
	}
	// A later error frame completes any unfinished frame for the client, so the frame tracker
	// must count it before numbering that error frame.
	if pending, ok := framer.Pending(); ok && observeFrame != nil {
		observeFrame(pending)
	}
	return classifyStreamReadFailure(readErr, idle), message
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
