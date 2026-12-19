package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/mcproxy"
	"github.com/tsukisic/capgate/internal/observe"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/requestid"
)

type dispatchSlots struct {
	busy    bool
	release func()
}

func (s *dispatchSlots) TryAcquire(context.Context, string, int) (func(), bool) {
	return s.release, !s.busy
}

type dispatchPayload struct {
	observe.ToolPayload
	beforeRecord func()
}

func (p *dispatchPayload) MarshalJSON() ([]byte, error) {
	p.beforeRecord()
	return json.Marshal(p.ToolPayload)
}

func TestMCPDispatchMixedBatch(t *testing.T) {
	db := pgtest.Open(t)
	log := slog.New(slog.DiscardHandler)
	upstream := newTestRemoteMCPServer(t, func(s *mcp.Server) {
		s.AddTool(&mcp.Tool{Name: "echo", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil
		})
	}, nil)
	mgr := mcproxy.New([]config.MCPUpstream{{ID: "alpha", URL: upstream.URL, Timeout: 2 * time.Second}}, log)
	t.Cleanup(mgr.Close)
	prefix := "docs/"
	slots := &dispatchSlots{busy: true}
	tools := knowledgeTools{accounting: ledger.New(db), log: log, observer: observe.NewRecorder(db, log), slots: slots, mcpManager: mgr,
		access: testEntitlementSnapshot("alice", 1, []string{listKnowledge, "alpha__echo"}, entitlement.Grant{Mode: entitlement.Read, Prefix: &prefix})}
	ctx := identity.WithContext(t.Context(), identity.Principal{ProjectID: "p1", ConsumerID: "alice"})
	r := httptest.NewRequestWithContext(requestid.WithContext(ctx, "batch"), "POST", "/mcp", nil)
	recorded, released := false, false
	slots.release = func() {
		var count int
		if err := db.Raw("SELECT count(*) FROM capgate.request_observations WHERE request_id = 'batch'").Scan(&count).Error; err != nil || count != 1 || !recorded {
			t.Fatalf("release before observation: count=%d err=%v", count, err)
		}
		released = true
	}
	// Drive one legacy POST's middleware sequentially so the first admitted call is deterministic.
	dispatch := tools.dispatchMiddleware(r)(func(ctx context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
		if id := requestid.FromContext(ctx); id != "batch" {
			t.Fatalf("first admitted ID = %q", id)
		}
		observeToolCall(ctx, observe.KindKBTool, &dispatchPayload{beforeRecord: func() {
			var status string
			if err := db.Raw("SELECT status FROM capgate.requests WHERE id = 'batch'").Scan(&status).Error; err != nil || status != "ok" {
				t.Fatalf("observation before finish: status=%q err=%v", status, err)
			}
			recorded = true
		}})
		return &mcp.CallToolResult{}, nil
	})
	invoke := func(name string, rejected bool) {
		t.Helper()
		res, err := dispatch(ctx, "tools/call", &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: name, Arguments: json.RawMessage(`{}`)}})
		if err != nil || res.(*mcp.CallToolResult).IsError != rejected {
			t.Fatalf("%s: %+v err=%v", name, res, err)
		}
	}
	invoke("alpha__denied", true)
	invoke(listKnowledge, true)
	slots.busy = false
	invoke(listKnowledge, false)
	if !released {
		t.Fatal("builtin slot not released")
	}
	slots.release = func() {}
	invoke("alpha__echo", false)
	var remoteID string
	if err := db.Raw("SELECT id FROM capgate.requests WHERE capability = 'alpha__echo'").Scan(&remoteID).Error; err != nil || remoteID == "" || remoteID == "batch" {
		t.Fatalf("remote ID = %q err=%v", remoteID, err)
	}
}
