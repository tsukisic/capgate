package proxy

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/protocol/ir"
	"github.com/tsukisic/capgate/internal/route"
	"github.com/tsukisic/capgate/internal/upstreamslots"
)

type stubLeaseSlots struct {
	acquire func(ctx context.Context, upstream string) (context.Context, func(), bool, error)
}

func (s stubLeaseSlots) AcquireUpstream(ctx context.Context, upstream string) (context.Context, func(), bool, error) {
	return s.acquire(ctx, upstream)
}

func TestDispatchFailClosedOnUpstreamLeaseError(t *testing.T) {
	p := New(upstreamslots.New(nil)).WithLeaseSlots(stubLeaseSlots{
		acquire: func(ctx context.Context, _ string) (context.Context, func(), bool, error) {
			return ctx, nil, false, errors.New("redis down")
		},
	})
	candidates := []route.Candidate{
		{Upstream: config.Upstream{ID: "u1", BaseURL: "http://127.0.0.1:1/v1", Protocol: protocol.ProtocolChat, MaxConcurrency: 1}, Model: "m1"},
		{Upstream: config.Upstream{ID: "u2", BaseURL: "http://127.0.0.1:1/v1", Protocol: protocol.ProtocolChat, MaxConcurrency: 1}, Model: "m2"},
	}
	req := httptest.NewRequest("POST", "/v1/chat/completions", nil)
	w := httptest.NewRecorder()
	c := call.Call{ID: "r1", Protocol: protocol.ProtocolChat, Capability: "chat", StartedAt: time.Now()}
	out := p.DispatchCandidates(w, req, c, candidates, Request{
		Protocol: protocol.ProtocolChat,
		Raw:      []byte(`{"model":"chat","messages":[{"role":"user","content":"hi"}]}`),
		IR:       ir.Request{Model: "chat"},
	})
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 (body=%s)", w.Code, w.Body)
	}
	if !strings.Contains(w.Body.String(), `"code":"admission_unavailable"`) {
		t.Fatalf("expected admission_unavailable, got %s", w.Body)
	}
	if out.RequestStatus() != call.RequestUpstreamFailed {
		t.Fatalf("request status = %q, want upstream_failed", out.RequestStatus())
	}
}
