package server

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/delegation"
	"github.com/tsukisic/capgate/internal/entitlement"
	pb "github.com/tsukisic/capgate/internal/gen/knowledge/v1"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/tools/kb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type tenantErrorKnowledge struct {
	pb.UnimplementedKnowledgeServer
	verifier *delegation.Verifier
}

func (s tenantErrorKnowledge) verify(ctx context.Context) (delegation.Claims, error) {
	if !slices.Equal(metadata.ValueFromIncomingContext(ctx, "authorization"), []string{"Bearer internal-only"}) {
		return delegation.Claims{}, status.Error(codes.Unauthenticated, "missing service token")
	}
	tokens := metadata.ValueFromIncomingContext(ctx, delegation.MetadataKey)
	if len(tokens) != 1 {
		return delegation.Claims{}, status.Error(codes.Unauthenticated, "invalid delegation token")
	}
	claims, err := s.verifier.Verify(tokens[0])
	if err != nil {
		return delegation.Claims{}, status.Error(codes.Unauthenticated, "invalid delegation token")
	}
	return claims, nil
}

func (s tenantErrorKnowledge) Search(ctx context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
	if _, err := s.verify(ctx); err != nil {
		return nil, err
	}
	switch req.GetScope() {
	case "beta/":
		return nil, status.Error(codes.PermissionDenied, "read access denied")
	case "unauth/":
		return nil, status.Error(codes.Unauthenticated, "delegated query embedding authentication failed")
	default:
		return &pb.SearchResponse{}, nil
	}
}

func (s tenantErrorKnowledge) List(ctx context.Context, req *pb.ListRequest) (*pb.ListResponse, error) {
	if _, err := s.verify(ctx); err != nil {
		return nil, err
	}
	if req.GetPrefix() == "unauth/" {
		return nil, status.Error(codes.Unauthenticated, "invalid delegation token")
	}
	if req.GetPrefix() == "beta/" {
		return nil, status.Error(codes.PermissionDenied, "read access denied")
	}
	return &pb.ListResponse{}, nil
}

func (s tenantErrorKnowledge) Read(ctx context.Context, req *pb.ReadRequest) (*pb.ReadResponse, error) {
	if _, err := s.verify(ctx); err != nil {
		return nil, err
	}
	if req.Uri == "kb://beta/private.md" {
		return nil, status.Error(codes.PermissionDenied, "read access denied")
	}
	return &pb.ReadResponse{VersionSeq: 1}, nil
}

func (s tenantErrorKnowledge) UpdateTags(ctx context.Context, req *pb.UpdateTagsRequest) (*pb.UpdateTagsResponse, error) {
	if _, err := s.verify(ctx); err != nil {
		return nil, err
	}
	if req.Path == "beta/private.md" {
		return nil, status.Error(codes.PermissionDenied, "write access denied")
	}
	return &pb.UpdateTagsResponse{}, nil
}

func (s tenantErrorKnowledge) DeleteDocument(ctx context.Context, req *pb.DeleteDocumentRequest) (*pb.DeleteDocumentResponse, error) {
	if _, err := s.verify(ctx); err != nil {
		return nil, err
	}
	if req.Path == "beta/private.md" {
		return nil, status.Error(codes.PermissionDenied, "write access denied")
	}
	return &pb.DeleteDocumentResponse{}, nil
}

func (s tenantErrorKnowledge) GetJob(ctx context.Context, req *pb.GetJobRequest) (*pb.GetJobResponse, error) {
	if _, err := s.verify(ctx); err != nil {
		return nil, err
	}
	if req.JobId == "foreign-job" {
		return nil, status.Error(codes.PermissionDenied, "job access denied")
	}
	return &pb.GetJobResponse{JobId: req.JobId, State: pb.JobState_JOB_STATE_DONE}, nil
}

func (s tenantErrorKnowledge) CreateDocument(stream pb.Knowledge_CreateDocumentServer) error {
	if _, err := s.verify(stream.Context()); err != nil {
		return err
	}
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	switch first.GetMetadata().GetPath() {
	case "alpha/private.md":
		return status.Error(codes.PermissionDenied, "write access denied")
	case "unauth/private.md":
		return status.Error(codes.Unauthenticated, "invalid delegation token")
	}
	for {
		if _, err := stream.Recv(); err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
	}
	return stream.SendAndClose(&pb.CreateDocumentResponse{JobId: testKBJob})
}

func mountKnowledgeServer(t *testing.T, srv pb.KnowledgeServer) (*kb.Client, *atomic.Int32) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	rpc := grpc.NewServer(
		grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			calls.Add(1)
			return next(ctx, req)
		}),
		grpc.StreamInterceptor(func(s any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
			calls.Add(1)
			return next(s, stream)
		}),
	)
	pb.RegisterKnowledgeServer(rpc, srv)
	go func() { _ = rpc.Serve(listener) }()
	t.Cleanup(rpc.Stop)
	client, err := kb.New(listener.Addr().String(), "internal-only", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client, &calls
}

func mountKnowledgeCounter(t *testing.T) (*kb.Client, *atomic.Int32) {
	t.Helper()
	return mountKnowledgeServer(t, testKnowledge{})
}

func decodeTenantResponse[T any](t *testing.T, w *httptest.ResponseRecorder) T {
	t.Helper()
	var response T
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v (%s)", err, w.Body)
	}
	return response
}

func TestAPIKeyRoutes(t *testing.T) {
	const adminToken = "management-only"
	const serviceToken = "internal-only"

	pub, priv := mustTestEd25519(t)
	verifier, err := delegation.NewVerifier("k1", pub, nil)
	if err != nil {
		t.Fatal(err)
	}
	db := pgtest.Open(t)
	accounting := ledger.New(db)
	knowledge, knowledgeCalls := mountKnowledgeServer(t, tenantErrorKnowledge{verifier: verifier})
	var upstreamCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls.Add(1)
		if r.Header.Get("Authorization") != "" {
			t.Error("credential leaked to upstream")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[],"usage":{"prompt_tokens":2,"completion_tokens":3}}`)
	}))
	t.Cleanup(upstream.Close)

	cfg := config.Config{
		Upstreams: []config.Upstream{{ID: "up", Protocol: "chat", BaseURL: upstream.URL, MaxConcurrency: 1}},
		Capabilities: []config.Capability{
			{Name: "allowed-chat", Kind: "chat", Candidates: []config.Candidate{{Upstream: "up", Model: "model"}}},
			{Name: "other-chat", Kind: "chat", Candidates: []config.Candidate{{Upstream: "up", Model: "model"}}},
			{Name: "other-embed", Kind: "embedding"},
		},
	}
	cfg.Auth.Mode, cfg.Auth.AdminToken, cfg.Auth.KBServiceToken = config.AuthAPIKey, adminToken, serviceToken
	cfg.Auth.Delegation.KeyID = "k1"
	cfg.Auth.Delegation.PrivateKey = priv
	log := slog.New(slog.DiscardHandler)
	router := New(log, nil)
	RegisterRoutes(router, cfg, db, knowledge, accounting, log)

	send := func(method, path, token, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if path == "/mcp" {
			req = mcpPost(t.Context(), path, "2025-11-25", body)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		return serveKB(t, router, req, want)
	}
	manage := func(method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		return send(method, "/admin"+path, adminToken, body, want)
	}
	type keyResponse struct {
		Key, ID, Prefix string
	}
	issue := func(consumer string) keyResponse {
		t.Helper()
		w := manage("POST", "/consumers/"+consumer+"/keys", "", 201)
		key := decodeTenantResponse[keyResponse](t, w)
		if key.ID == "" || key.Prefix == "" || key.Key == key.Prefix ||
			!strings.HasPrefix(key.Key, key.Prefix) || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatal("invalid issuance response")
		}
		var hash []byte
		var prefix string
		err := db.Raw(`SELECT key_hash, key_prefix FROM capgate.api_keys WHERE id = ?`, key.ID).Row().Scan(&hash, &prefix)
		digest := sha256.Sum256([]byte(key.Key))
		if err != nil || !slices.Equal(hash, digest[:]) || prefix != key.Prefix {
			t.Fatalf("stored key digest or prefix differs: %v", err)
		}
		return key
	}
	const plan = `"name":"Limited","capabilities":{"allowed-chat":{},"search_knowledge":{},"save_knowledge":{}},"max_concurrency":2,"tpm":1024,"enforce_balance":false`
	manage("POST", "/projects", `{"id":"alpha","name":"Alpha"}`, 201)
	manage("POST", "/projects", `{"id":"beta","name":"Beta"}`, 201)
	manage("POST", "/plans", `{"id":"plan-a","project_id":"alpha",`+plan+`}`, 201)
	manage("POST", "/plans", `{"id":"plan-b","project_id":"beta",`+plan+`}`, 201)
	manage("POST", "/consumers", `{"id":"wrong","name":"Wrong","project_id":"beta","plan_id":"plan-a"}`, 404)
	manage("POST", "/consumers", `{"id":"alice","name":"Alice","project_id":"alpha","plan_id":"plan-a","kind":"end_user"}`, 201)
	manage("POST", "/consumers", `{"id":"bob","name":"Bob","project_id":"beta","plan_id":"plan-b"}`, 201)
	alice, bob := issue("alice"), issue("bob")

	grant := manage("POST", "/consumers/alice/grants", `{"mode":"read","prefix":"alpha/","tag":"ops"}`, 201)
	readGrant := decodeTenantResponse[struct{ ID int64 }](t, grant).ID
	manage("POST", "/consumers/alice/grants", `{"mode":"write","prefix":"alpha/","tag":"ops"}`, 400)
	manage("POST", "/consumers/bob/grants", `{"mode":"write","prefix":"beta/"}`, 201)

	resolver := identity.APIKeyResolver{DB: db, KBServiceToken: serviceToken}
	resolve := func(token string) (identity.Principal, bool) {
		req := httptest.NewRequest("GET", "/v1/models", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		return resolver.Resolve(req)
	}
	p, ok := resolve(alice.Key)
	if !ok || p != (identity.Principal{
		ProjectID: "alpha", ConsumerID: "alice", CallerID: "alice", Kind: identity.KindEndUser,
		PlanID: "plan-a", ConsumerVersion: 2, PlanVersion: 1, EntitlementEpoch: 1,
	}) {
		t.Fatalf("principal: %+v, resolved=%t", p, ok)
	}
	snapshot, err := entitlement.Load(t.Context(), db, p)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Plan.MaxConcurrency != 2 || snapshot.Plan.TPM == nil || *snapshot.Plan.TPM != 1024 ||
		snapshot.Plan.EnforceBalance || len(snapshot.Grants) != 1 ||
		snapshot.Grants[0].Prefix == nil || *snapshot.Grants[0].Prefix != "alpha/" ||
		snapshot.Grants[0].Tag == nil || *snapshot.Grants[0].Tag != "ops" {
		t.Fatalf("entitlement: %+v", snapshot)
	}
	p, ok = resolve(serviceToken)
	if !ok || p.CallerID != identity.KBCallerID || p.Kind != identity.KindService {
		t.Fatalf("service principal: %+v, resolved=%t", p, ok)
	}
	for _, token := range []string{alice.Key, bob.Key, serviceToken, "unknown"} {
		send("GET", "/admin/requests", token, "", 401)
		send("POST", "/admin/projects", token, `{"id":"unwanted","name":"Unwanted"}`, 401)
	}
	send("GET", "/admin/requests", adminToken, "", 200)
	send("GET", "/admin/capabilities", adminToken, "", 200)
	send("GET", "/v1/models", adminToken, "", 401)
	send("GET", "/v1/models", "unknown", "", 401)

	checkModels := func(token string, want ...string) {
		t.Helper()
		w := send("GET", "/v1/models", token, "", 200)
		data := decodeTenantResponse[struct{ Data []struct{ ID string } }](t, w).Data
		var names []string
		for _, model := range data {
			names = append(names, model.ID)
		}
		if !slices.Equal(names, want) {
			t.Fatalf("models: %v, want %v", names, want)
		}
	}
	checkModels(alice.Key, "allowed-chat")
	allowed := send("POST", "/v1/chat/completions", alice.Key, `{"model":"allowed-chat","messages":[{"role":"user","content":"hi"}]}`, 200)
	row, _, _, err := accounting.Request(t.Context(), allowed.Header().Get("X-Request-Id"))
	if err != nil || row.ProjectID != "alpha" || row.ConsumerID != "alice" || row.CallerID != "alice" {
		t.Fatalf("request ownership: %+v, %v", row, err)
	}
	manage("GET", "/requests/"+row.ID, "", 200)
	for _, denied := range []struct{ path, body string }{
		{"/chat/completions", `{"model":"other-chat","messages":[{"role":"user","content":"hi"}]}`},
		{"/responses", `{"model":"other-chat","input":"hi"}`},
		{"/embeddings", `{"model":"other-embed","input":"hi"}`},
	} {
		w := send("POST", "/v1"+denied.path, alice.Key, denied.body, 403)
		if response := decodeTenantResponse[struct{ Error struct{ Code string } }](t, w); response.Error.Code != "forbidden" {
			t.Fatalf("missing forbidden error: %s", w.Body)
		}
	}
	if n := upstreamCalls.Load(); n != 1 {
		t.Fatalf("upstream calls = %d, want 1", n)
	}
	req := httptest.NewRequest("POST", "/v1/embeddings", strings.NewReader(`{"model":"other-embed","input":"hi"}`))
	req.Header.Set("Authorization", "Bearer "+serviceToken)
	req.Header.Set("X-Parent-Request-Id", row.ID)
	w := serveKB(t, router, req, 401)
	if !strings.Contains(w.Body.String(), "invalid_delegation") {
		t.Fatalf("service callback: %s", w.Body)
	}

	const listBody = `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`
	checkTools := func(token string, want ...string) {
		t.Helper()
		w := send("POST", "/mcp", token, listBody, 200)
		list := decodeTenantResponse[struct{ Result mcp.ListToolsResult }](t, w)
		var names []string
		for _, tool := range list.Result.Tools {
			names = append(names, tool.Name)
		}
		if !slices.Equal(names, want) {
			t.Fatalf("tools: %v, want %v; %s", names, want, w.Body)
		}
	}
	checkToolError := func(token, name, args, reason string, wantLedger call.RequestStatus) {
		t.Helper()
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":%q,"arguments":%s}}`, name, args)
		w := send("POST", "/mcp", token, body, 200)
		result := decodeTenantResponse[struct {
			Result struct {
				IsError bool
				Content []struct{ Text string }
			}
		}](t, w).Result
		if !result.IsError || len(result.Content) != 1 || !strings.Contains(result.Content[0].Text, reason) {
			t.Fatalf("expected tool error %q: %s", reason, w.Body)
		}
		if wantLedger != "" {
			reqRow, _, _, err := accounting.Request(t.Context(), w.Header().Get("X-Request-Id"))
			if err != nil || reqRow.Status != wantLedger {
				t.Fatalf("mcp tool ledger status = %+v, err=%v, want %s", reqRow, err, wantLedger)
			}
		}
	}
	checkTools(alice.Key, "search_knowledge")
	checkTools(bob.Key, "save_knowledge")
	checkToolError(alice.Key, "save_knowledge", `{"path":"beta/private.md","content":"hi"}`, "consumer plan and grants", "")
	checkToolError(alice.Key, "grep_knowledge", `{"pattern":"secret"}`, "consumer plan and grants", "")
	// Multi-tenant MCP calls now reach KB with delegation; PermissionDenied and Unauthenticated map to RequestRejected.
	checkToolError(alice.Key, "search_knowledge", `{"query":"secret","scope":"beta/"}`, "Permission denied: read access denied", call.RequestRejected)
	checkToolError(alice.Key, "search_knowledge", `{"query":"secret","scope":"unauth/"}`, "Authentication failed: delegated query embedding authentication failed", call.RequestRejected)
	checkToolError(bob.Key, "save_knowledge", `{"path":"alpha/private.md","content":"hi"}`, "Permission denied: write access denied", call.RequestRejected)
	// Authorized MCP call succeeds in multi-tenant mode.
	okMCP := send("POST", "/mcp", alice.Key, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search_knowledge","arguments":{"query":"ok","scope":"alpha/"}}}`, 200)
	if strings.Contains(okMCP.Body.String(), `"isError":true`) {
		t.Fatalf("authorized multi-tenant MCP search failed: %s", okMCP.Body)
	}
	send("POST", "/mcp", serviceToken, listBody, 401)

	// Multi-tenant /api/kb/* calls reach KB and map gRPC PermissionDenied -> 403, Unauthenticated -> 401.
	send("GET", "/api/kb/documents?prefix=alpha/", alice.Key, "", 200)
	send("GET", "/api/kb/documents?prefix=beta/", alice.Key, "", 403)
	send("GET", "/api/kb/documents?prefix=unauth/", alice.Key, "", 401)
	send("GET", "/api/kb/documents/beta/private.md", alice.Key, "", 403)
	send("PATCH", "/api/kb/documents/beta/private.md", alice.Key, `{"tags":["x"]}`, 403)
	send("DELETE", "/api/kb/documents/beta/private.md", alice.Key, "", 403)
	send("GET", "/api/kb/jobs/foreign-job", alice.Key, "", 403)

	// Streaming upload PermissionDenied (403) and Unauthenticated (401) both record call.RequestRejected.
	for _, tc := range []struct {
		path string
		want int
	}{
		{"alpha/private.md", 403},
		{"unauth/private.md", 401},
	} {
		upReq := kbMultipart(t, tc.path, "content")
		upReq.Header.Set("Authorization", "Bearer "+bob.Key)
		upResp := serveKB(t, router, upReq, tc.want)
		upRow, _, _, err := accounting.Request(t.Context(), upResp.Header().Get("X-Request-Id"))
		if err != nil || upRow.Status != call.RequestRejected {
			t.Fatalf("upload %s ledger status = %+v, err=%v, want rejected", tc.path, upRow, err)
		}
	}
	okUpload := kbMultipart(t, "beta/allowed.md", "content")
	okUpload.Header.Set("Authorization", "Bearer "+bob.Key)
	serveKB(t, router, okUpload, 202)
	if n := knowledgeCalls.Load(); n == 0 {
		t.Fatalf("expected multi-tenant KB RPC calls > 0, got %d", n)
	}

	manage("PUT", "/plans/plan-a", `{"name":"Updated","capabilities":{"other-chat":{},"search_knowledge":{}},"max_concurrency":3}`, 204)
	checkModels(alice.Key, "other-chat")
	checkModels(bob.Key, "allowed-chat")
	p, ok = resolve(alice.Key)
	if !ok || p.PlanVersion != 2 || p.ConsumerVersion != 2 {
		t.Fatalf("plan version not updated: %+v", p)
	}
	manage("DELETE", fmt.Sprintf("/grants/%d", readGrant), "", 204)
	checkTools(alice.Key)
	p, ok = resolve(alice.Key)
	if !ok || p.ConsumerVersion != 3 {
		t.Fatalf("grant removal version: %+v", p)
	}
	another := issue("alice")
	manage("DELETE", "/keys/"+alice.ID, "", 204)
	send("GET", "/v1/models", alice.Key, "", 401)
	send("POST", "/mcp", alice.Key, listBody, 401)
	p, ok = resolve(another.Key)
	if !ok || p.ConsumerVersion != 4 {
		t.Fatalf("key revocation version: %+v", p)
	}
	manage("POST", "/consumers/alice/disable", "", 204)
	send("GET", "/v1/models", another.Key, "", 401)
	send("GET", "/api/kb/documents", another.Key, "", 401)
	manage("POST", "/consumers/alice/keys", "", 404)
	checkModels(bob.Key, "allowed-chat")
	var version int64
	err = db.Raw(`SELECT version FROM capgate.consumers WHERE id = 'alice'`).Row().Scan(&version)
	if err != nil || version != 5 {
		t.Fatalf("disable version = %d, %v", version, err)
	}
}

func TestSingleUserRouteRegistration(t *testing.T) {
	db := pgtest.Open(t)
	knowledge, knowledgeCalls := mountKnowledgeCounter(t)
	cfg := config.Config{}
	cfg.Auth.StaticToken = "door"
	cfg.Auth.KBServiceToken = "internal-only"
	log := slog.New(slog.DiscardHandler)
	router := New(log, nil)
	RegisterRoutes(router, cfg, db, knowledge, ledger.New(db), log)

	for _, path := range []string{"/admin/requests", "/api/kb/documents?prefix=empty/", "/v1/models"} {
		req := httptest.NewRequest("GET", path, nil)
		serveKB(t, router, req, 401)
		req.Header.Set("Authorization", "Bearer door")
		serveKB(t, router, req, 200)
	}
	req := mcpPost(t.Context(), "/mcp", "2025-11-25", `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`)
	w := serveKB(t, router, req, 200)
	list := decodeTenantResponse[struct{ Result mcp.ListToolsResult }](t, w)
	// single_user mode lists every built-in tool, including the v1.3 job lookup.
	if n := len(list.Result.Tools); n != 6 {
		t.Fatalf("single_user MCP tool count = %d, want 6", n)
	}
	if n := knowledgeCalls.Load(); n != 1 {
		t.Fatalf("single_user KB calls = %d, want 1", n)
	}
}
