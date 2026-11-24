package server

import (
	"context"
	"net/http"
	"strings"
)

type (
	traceContextKey          struct{}
	delegatedTraceContextKey struct{}
)

func withTraceID(ctx context.Context, traceID string) context.Context {
	return context.WithValue(ctx, traceContextKey{}, traceID)
}

func traceIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(traceContextKey{}).(string)
	return id
}

func withDelegatedTrace(ctx context.Context, traceID string) context.Context {
	return context.WithValue(ctx, delegatedTraceContextKey{}, traceID)
}

func delegatedTraceFromContext(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(delegatedTraceContextKey{}).(string)
	return id, ok && id != ""
}

// resolveTraceID prefers X-Trace-Id, falls back to W3C traceparent, and finally
// to the delegated token's tid for service callbacks without trace headers.
func resolveTraceID(r *http.Request) string {
	if id := strings.TrimSpace(r.Header.Get("X-Trace-Id")); id != "" {
		return id
	}
	if id, ok := parseTraceparent(r.Header.Get("traceparent")); ok {
		return id
	}
	if id, ok := delegatedTraceFromContext(r.Context()); ok {
		return id
	}
	return ""
}

// parseTraceparent validates W3C Trace Context traceparent headers and returns
// the 32-char lowercase hex trace-id.
func parseTraceparent(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", false
	}
	parts := strings.Split(trimmed, "-")
	if len(parts) < 4 {
		return "", false
	}
	version, traceID, parentID, flags := parts[0], parts[1], parts[2], parts[3]
	if !isLowerHex(version, 2) || version == "ff" {
		return "", false
	}
	if version == "00" && len(parts) != 4 {
		return "", false
	}
	if !isLowerHex(traceID, 32) || isAllZero(traceID) {
		return "", false
	}
	if !isLowerHex(parentID, 16) || isAllZero(parentID) {
		return "", false
	}
	if !isLowerHex(flags, 2) {
		return "", false
	}
	return traceID, true
}

func isLowerHex(s string, length int) bool {
	if len(s) != length {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func isAllZero(s string) bool {
	for i := range len(s) {
		if s[i] != '0' {
			return false
		}
	}
	return true
}
