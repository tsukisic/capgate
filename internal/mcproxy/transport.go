package mcproxy

import (
	"bytes"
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
	ErrRedirectNotAllowed  = errors.New("mcproxy: upstream redirect blocked")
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
	dispatched atomic.Bool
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

func (t *callTracker) markDispatched() {
	if t != nil {
		t.dispatched.Store(true)
	}
}

func (t *callTracker) wasDispatched() bool {
	return t != nil && t.dispatched.Load()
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

	tracker.markDispatched()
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
	// Fully buffer the stateless response up to max_response_bytes+1 BEFORE handing
	// it to the SDK so chunked JSON and SSE responses cannot deliver a result while
	// trailing payload exceeds the configured cap.
	if rt.maxResponseBytes > 0 && resp.Body != nil {
		data, readErr := readBounded(resp.Body, rt.maxResponseBytes)
		if readErr != nil {
			if errors.Is(readErr, ErrResponseTooLarge) {
				tracker.markTooLarge()
			}
			return nil, readErr
		}
		resp.Body = io.NopCloser(bytes.NewReader(data))
		resp.ContentLength = int64(len(data))
	}
	return resp, nil
}

// readBounded reads up to maxBytes+1 bytes from rc, always closing rc.
// If the stream yields more than maxBytes bytes, it returns ErrResponseTooLarge
// instead of silently truncating to io.EOF.
func readBounded(rc io.ReadCloser, maxBytes int64) ([]byte, error) {
	defer func() { _ = rc.Close() }()
	data, err := io.ReadAll(io.LimitReader(rc, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, ErrResponseTooLarge
	}
	return data, nil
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
