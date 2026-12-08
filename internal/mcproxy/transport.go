package mcproxy

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
)

const (
	maxRedirectHops  = 5
	sessionIDHeader  = "Mcp-Session-Id"
	traceIDHeader    = "X-Trace-Id"
	authHeader       = "Authorization"
	defaultHTTPPort  = "80"
	defaultHTTPSPort = "443"
)

var (
	ErrUnknownUpstream     = errors.New("mcproxy: unknown upstream")
	ErrStatefulUpstream    = errors.New("mcproxy: stateful upstream session is not supported")
	ErrResponseTooLarge    = errors.New("mcproxy: upstream response exceeded max_response_bytes")
	ErrUpstreamKeyMissing  = errors.New("mcproxy: upstream api key env is empty")
	ErrCrossOriginRedirect = errors.New("mcproxy: cross-origin redirect blocked")
	ErrRedirectLimit       = errors.New("mcproxy: redirect limit exceeded")
	ErrManagerClosed       = errors.New("mcproxy: manager is closed")
)

type traceIDKey struct{}
type callTrackerKey struct{}

func withTraceID(ctx context.Context, traceID string) context.Context {
	if traceID == "" {
		return ctx
	}
	return context.WithValue(ctx, traceIDKey{}, traceID)
}

func traceIDFromContext(ctx context.Context) string {
	v, _ := ctx.Value(traceIDKey{}).(string)
	return v
}

type callTracker struct {
	httpStatus atomic.Int32
	tooLarge   atomic.Bool
	stateful   atomic.Bool
	keyMissing atomic.Bool
}

func withCallTracker(ctx context.Context, tracker *callTracker) context.Context {
	return context.WithValue(ctx, callTrackerKey{}, tracker)
}

func callTrackerFromContext(ctx context.Context) *callTracker {
	t, _ := ctx.Value(callTrackerKey{}).(*callTracker)
	return t
}

func (t *callTracker) setHTTPStatus(code int) {
	if t != nil {
		t.httpStatus.Store(int32(code))
	}
}

func (t *callTracker) getHTTPStatus() int {
	if t == nil {
		return 0
	}
	return int(t.httpStatus.Load())
}

func (t *callTracker) markTooLarge() {
	if t != nil {
		t.tooLarge.Store(true)
	}
}

func (t *callTracker) markStateful() {
	if t != nil {
		t.stateful.Store(true)
	}
}

func (t *callTracker) markKeyMissing() {
	if t != nil {
		t.keyMissing.Store(true)
	}
}

type upstreamRoundTripper struct {
	base             http.RoundTripper
	apiKeyEnv        string
	maxResponseBytes int64
}

func (rt *upstreamRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	tracker := callTrackerFromContext(req.Context())
	cloned := req.Clone(req.Context())
	cloned.Header.Del(authHeader)
	if rt.apiKeyEnv != "" {
		token := os.Getenv(rt.apiKeyEnv)
		if token == "" {
			tracker.markKeyMissing()
			return nil, ErrUpstreamKeyMissing
		}
		cloned.Header.Set(authHeader, "Bearer "+token)
	}
	cloned.Header.Del(traceIDHeader)
	if traceID := traceIDFromContext(req.Context()); traceID != "" {
		cloned.Header.Set(traceIDHeader, traceID)
	}

	resp, err := rt.base.RoundTrip(cloned)
	if err != nil {
		return nil, err
	}
	tracker.setHTTPStatus(resp.StatusCode)

	if strings.TrimSpace(resp.Header.Get(sessionIDHeader)) != "" {
		_ = resp.Body.Close()
		tracker.markStateful()
		return nil, ErrStatefulUpstream
	}
	if rt.maxResponseBytes > 0 && resp.ContentLength > rt.maxResponseBytes {
		_ = resp.Body.Close()
		tracker.markTooLarge()
		return nil, ErrResponseTooLarge
	}
	if rt.maxResponseBytes > 0 && resp.Body != nil {
		resp.Body = &boundedReadCloser{
			rc:         resp.Body,
			remaining:  rt.maxResponseBytes,
			onOverflow: tracker.markTooLarge,
		}
	}
	return resp, nil
}

// boundedReadCloser permits up to remaining bytes and returns ErrResponseTooLarge
// upon observing byte remaining+1, avoiding silent truncation to io.EOF.
type boundedReadCloser struct {
	rc         io.ReadCloser
	remaining  int64
	overflowed bool
	onOverflow func()
}

func (b *boundedReadCloser) Read(p []byte) (int, error) {
	if b.overflowed {
		return 0, ErrResponseTooLarge
	}
	if b.remaining == 0 {
		var probe [1]byte
		n, err := b.rc.Read(probe[:])
		if n > 0 {
			b.triggerOverflow()
			return 0, ErrResponseTooLarge
		}
		return 0, err
	}
	if len(p) == 0 {
		return b.rc.Read(p)
	}
	buf := p
	if int64(len(buf)) > b.remaining+1 {
		buf = buf[:b.remaining+1]
	}
	n, err := b.rc.Read(buf)
	if int64(n) > b.remaining {
		b.remaining = 0
		b.triggerOverflow()
		return 0, ErrResponseTooLarge
	}
	b.remaining -= int64(n)
	return n, err
}

func (b *boundedReadCloser) triggerOverflow() {
	b.overflowed = true
	if b.onOverflow != nil {
		b.onOverflow()
	}
}

func (b *boundedReadCloser) Close() error {
	return b.rc.Close()
}

func sameOrigin(a, b *url.URL) bool {
	if a == nil || b == nil {
		return false
	}
	schemeA := strings.ToLower(a.Scheme)
	schemeB := strings.ToLower(b.Scheme)
	if schemeA != schemeB {
		return false
	}
	if !strings.EqualFold(a.Hostname(), b.Hostname()) {
		return false
	}
	return effectivePort(schemeA, a.Port()) == effectivePort(schemeB, b.Port())
}

func effectivePort(scheme, port string) string {
	if port != "" {
		return port
	}
	switch scheme {
	case "http":
		return defaultHTTPPort
	case "https":
		return defaultHTTPSPort
	default:
		return ""
	}
}
