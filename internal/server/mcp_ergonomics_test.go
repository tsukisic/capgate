package server

import (
	"context"
	"encoding/json"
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

	"github.com/gin-gonic/gin"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/capgate/internal/entitlement"
	pb "github.com/tsukisic/capgate/internal/gen/knowledge/v1"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/tools/kb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type spyConsumerSlots struct {
	acquireCalls atomic.Int32
	allow        bool
}

func (s *spyConsumerSlots) TryAcquire(_ context.Context, _ string, _ int) (func(), bool) {
	s.acquireCalls.Add(1)
	if !s.allow {
		return nil, false
	}
	return func() {}, true
}

type staticEntitlementResolver struct {
	consumers map[string]struct {
		principal identity.Principal
		snapshot  *entitlement.Snapshot
	}
}

func (r staticEntitlementResolver) Resolve(req *http.Request) (identity.Principal, bool) {
	token, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return identity.Principal{}, false
	}
	entry, found := r.consumers[token]
	if !found {
		return identity.Principal{}, false
	}
	return entry.principal, true
}

func (r staticEntitlementResolver) Middleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		token, _ := strings.CutPrefix(c.GetHeader("Authorization"), "Bearer ")
		entry := r.consumers[token]
		if entry.snapshot != nil {
			c.Request = c.Request.WithContext(entitlement.WithContext(c.Request.Context(), entry.snapshot))
		}
		c.Next()
	}
}

func testEntitlementSnapshot(slotKey string, slotLimit int, caps []string, grants ...entitlement.Grant) *entitlement.Snapshot {
	capMap := make(map[string]json.RawMessage, len(caps))
	for _, capName := range caps {
		capMap[capName] = json.RawMessage("{}")
	}
	return &entitlement.Snapshot{
		Plan: entitlement.Plan{
			Capabilities:   capMap,
			MaxConcurrency: int32(slotLimit),
		},
		Grants:    grants,
		SlotKey:   slotKey,
		SlotLimit: slotLimit,
	}
}

func TestMCPErgonomicsDiscovery(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	router := New(log, nil)
	registerMCP(router.Group("/mcp", Authenticate(testStaticResolver{StaticToken: "door"})), nil, nil, log, nil, nil, nil, nil)

	post := func(body string) *httptest.ResponseRecorder {
		t.Helper()
		req := mcpPost(t.Context(), "/mcp", "2025-11-25", body)
		return serveKB(t, router, req, http.StatusOK)
	}

	initRec := post(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`)
	var initResp struct {
		Result struct {
			Instructions string `json:"instructions"`
			Capabilities struct {
				Prompts *mcp.PromptCapabilities `json:"prompts"`
			} `json:"capabilities"`
		} `json:"result"`
	}
	if err := json.Unmarshal(initRec.Body.Bytes(), &initResp); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"outline=true",
		"kb://<path>#chunk-N",
		"POST /api/kb/documents",
		"multipart/form-data",
		"PDF",
		"HTML",
		"MD",
		"TXT",
		"10 MiB",
		"Bearer",
		"get_job_status",
	} {
		if !strings.Contains(initResp.Result.Instructions, want) {
			t.Fatalf("initialize instructions missing %q: %q", want, initResp.Result.Instructions)
		}
	}
	if initResp.Result.Capabilities.Prompts == nil {
		t.Fatalf("expected prompts capability in initialize response: %s", initRec.Body)
	}

	toolsRec := post(`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`)
	var toolsResp struct {
		Result mcp.ListToolsResult `json:"result"`
	}
	if err := json.Unmarshal(toolsRec.Body.Bytes(), &toolsResp); err != nil {
		t.Fatal(err)
	}
	var jobTool *mcp.Tool
	for _, tool := range toolsResp.Result.Tools {
		if tool.Name == getJobStatus {
			jobTool = tool
			break
		}
	}
	if jobTool == nil {
		t.Fatalf("missing %s tool in tools/list", getJobStatus)
	}
	if !strings.Contains(jobTool.Description, saveKnowledge) || !strings.Contains(jobTool.Description, "POST /api/kb/documents") {
		t.Fatalf("unexpected %s description: %q", getJobStatus, jobTool.Description)
	}
}

func TestMCPPromptEntitlementIsolationAndZeroOverhead(t *testing.T) {
	readPrefix := "docs/"
	writePrefix := "docs/"
	readGrant := entitlement.Grant{Mode: entitlement.Read, Prefix: &readPrefix}
	writeGrant := entitlement.Grant{Mode: entitlement.Write, Prefix: &writePrefix}

	resolver := staticEntitlementResolver{
		consumers: map[string]struct {
			principal identity.Principal
			snapshot  *entitlement.Snapshot
		}{
			"no-grant": {
				principal: identity.Principal{ProjectID: "p1", ConsumerID: "c-no-grant", CallerID: "c-no-grant"},
				snapshot:  testEntitlementSnapshot("c-no-grant", 1, []string{searchKnowledge, saveKnowledge}),
			},
			"write-only": {
				principal: identity.Principal{ProjectID: "p1", ConsumerID: "c-write-only", CallerID: "c-write-only"},
				snapshot:  testEntitlementSnapshot("c-write-only", 1, []string{searchKnowledge, saveKnowledge}, writeGrant),
			},
			"read-grant-no-kb-tool": {
				principal: identity.Principal{ProjectID: "p1", ConsumerID: "c-chat-only", CallerID: "c-chat-only"},
				snapshot:  testEntitlementSnapshot("c-chat-only", 1, []string{"chat-default", saveKnowledge, getJobStatus}, readGrant),
			},
			"read-only": {
				principal: identity.Principal{ProjectID: "p1", ConsumerID: "c-read-only", CallerID: "c-read-only"},
				// Plan includes all KB read tools plus save_knowledge, but grants only allow read; write hint must still be omitted.
				snapshot: testEntitlementSnapshot("c-read-only", 1, []string{listKnowledge, searchKnowledge, grepKnowledge, readDocument, saveKnowledge, getJobStatus}, readGrant),
			},
			"read-write-full": {
				principal: identity.Principal{ProjectID: "p2", ConsumerID: "c-rw-full", CallerID: "c-rw-full"},
				snapshot:  testEntitlementSnapshot("c-rw-full", 1, []string{listKnowledge, saveKnowledge, getJobStatus}, readGrant, writeGrant),
			},
			"read-write-http-only": {
				principal: identity.Principal{ProjectID: "p2", ConsumerID: "c-rw-http", CallerID: "c-rw-http"},
				// Has KB write grant (allows HTTP POST /api/kb/documents) without save_knowledge MCP capability.
				snapshot: testEntitlementSnapshot("c-rw-http", 1, []string{grepKnowledge}, readGrant, writeGrant),
			},
		},
	}

	// accounting is nil (any StartTool call would panic) and slots are saturated (allow=false).
	slots := &spyConsumerSlots{allow: false}
	log := slog.New(slog.DiscardHandler)
	router := New(log, nil)
	mcpGroup := router.Group("/mcp", Authenticate(resolver), resolver.Middleware())
	registerMCP(mcpGroup, nil, nil, log, nil, slots, nil, nil)

	callMCP := func(token, version, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := mcpPost(t.Context(), "/mcp", version, body)
		req.Header.Set("Authorization", "Bearer "+token)
		return serveKB(t, router, req, http.StatusOK)
	}

	listPrompts := func(token string) []string {
		t.Helper()
		rec := callMCP(token, "2025-11-25", `{"jsonrpc":"2.0","id":1,"method":"prompts/list","params":{}}`)
		var resp struct {
			Result mcp.ListPromptsResult `json:"result"`
			Error  *jsonrpc.Error        `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal prompts/list (%s): %v (%s)", token, err, rec.Body)
		}
		if resp.Error != nil {
			t.Fatalf("unexpected prompts/list error (%s): %+v", token, resp.Error)
		}
		names := make([]string, 0, len(resp.Result.Prompts))
		for _, p := range resp.Result.Prompts {
			names = append(names, p.Name)
		}
		return names
	}

	getPrompt := func(token, name string) (string, *jsonrpc.Error) {
		t.Helper()
		payload, err := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      2,
			"method":  "prompts/get",
			"params":  map[string]any{"name": name},
		})
		if err != nil {
			t.Fatal(err)
		}
		rec := callMCP(token, "2025-11-25", string(payload))
		var resp struct {
			Result struct {
				Description string `json:"description"`
				Messages    []struct {
					Role    string `json:"role"`
					Content struct {
						Type string `json:"type"`
						Text string `json:"text"`
					} `json:"content"`
				} `json:"messages"`
			} `json:"result"`
			Error *jsonrpc.Error `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal prompts/get (%s, %s): %v (%s)", token, name, err, rec.Body)
		}
		if resp.Error != nil {
			return "", resp.Error
		}
		if len(resp.Result.Messages) != 1 || resp.Result.Messages[0].Role != "user" {
			t.Fatalf("unexpected prompt messages (%s): %+v", token, resp.Result.Messages)
		}
		return resp.Result.Messages[0].Content.Text, nil
	}

	// 1. Unauthorized consumers: prompts/list omits kb_usage_guide, initialize omits prompts capability,
	// and direct prompts/get is rejected with a JSON-RPC error.
	for _, token := range []string{"no-grant", "write-only", "read-grant-no-kb-tool"} {
		initRec := callMCP(token, "2025-11-25", `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`)
		var initResp struct {
			Result struct {
				Capabilities struct {
					Prompts *mcp.PromptCapabilities `json:"prompts"`
				} `json:"capabilities"`
			} `json:"result"`
		}
		if err := json.Unmarshal(initRec.Body.Bytes(), &initResp); err != nil {
			t.Fatal(err)
		}
		if initResp.Result.Capabilities.Prompts != nil {
			t.Fatalf("%s should not advertise prompts capability: %s", token, initRec.Body)
		}
		if names := listPrompts(token); len(names) != 0 {
			t.Fatalf("%s prompts/list = %v, want empty", token, names)
		}
		if _, rpcErr := getPrompt(token, kbUsageGuidePrompt); rpcErr == nil || rpcErr.Code != jsonrpc.CodeInvalidParams || !strings.Contains(rpcErr.Message, "not allowed") {
			t.Fatalf("%s direct prompts/get(%s) error = %+v, want unauthorized JSON-RPC error", token, kbUsageGuidePrompt, rpcErr)
		}
	}

	listTools := func(token string) map[string]bool {
		t.Helper()
		rec := callMCP(token, "2025-11-25", `{"jsonrpc":"2.0","id":3,"method":"tools/list","params":{}}`)
		var resp struct {
			Result mcp.ListToolsResult `json:"result"`
			Error  *jsonrpc.Error      `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal tools/list (%s): %v (%s)", token, err, rec.Body)
		}
		if resp.Error != nil {
			t.Fatalf("unexpected tools/list error (%s): %+v", token, resp.Error)
		}
		allowed := make(map[string]bool, len(resp.Result.Tools))
		for _, tool := range resp.Result.Tools {
			allowed[tool.Name] = true
		}
		return allowed
	}

	// 2. Read-only consumer: sees kb_usage_guide, gets full read guide + 4-line fallback checklist, NO write/upload hint.
	if names := listPrompts("read-only"); !slices.Equal(names, []string{kbUsageGuidePrompt}) {
		t.Fatalf("read-only prompts/list = %v, want [%s]", names, kbUsageGuidePrompt)
	}
	roText, rpcErr := getPrompt("read-only", kbUsageGuidePrompt)
	if rpcErr != nil {
		t.Fatalf("read-only prompts/get failed: %+v", rpcErr)
	}
	for _, want := range []string{
		listKnowledge, searchKnowledge, grepKnowledge, readDocument, "outline=true", "from_chunk", "version_seq", getJobStatus,
		"kb://<path>#chunk-N",
		"bm25=0", "results=0", "reranked=false", "truncated=true",
	} {
		if !strings.Contains(roText, want) {
			t.Fatalf("read-only prompt missing %q:\n%s", want, roText)
		}
	}
	for _, forbidden := range []string{"POST /api/kb/documents", saveKnowledge} {
		if strings.Contains(roText, forbidden) {
			t.Fatalf("read-only prompt leaked write/upload guidance %q:\n%s", forbidden, roText)
		}
	}

	// 3. Read+Write consumer (with save_knowledge capability): includes 1-sentence write/upload hint
	// and mentions ONLY tools present in tools/list.
	if names := listPrompts("read-write-full"); !slices.Equal(names, []string{kbUsageGuidePrompt}) {
		t.Fatalf("read-write-full prompts/list = %v, want [%s]", names, kbUsageGuidePrompt)
	}
	rwFullTools := listTools("read-write-full")
	rwFullText, rpcErr := getPrompt("read-write-full", kbUsageGuidePrompt)
	if rpcErr != nil {
		t.Fatalf("read-write-full prompts/get failed: %+v", rpcErr)
	}
	for _, want := range []string{listKnowledge, saveKnowledge, getJobStatus, "POST /api/kb/documents", "multipart/form-data", "10 MiB", "Bearer"} {
		if !strings.Contains(rwFullText, want) {
			t.Fatalf("read-write-full prompt missing %q:\n%s", want, rwFullText)
		}
	}
	for _, toolName := range []string{listKnowledge, searchKnowledge, grepKnowledge, readDocument, saveKnowledge, getJobStatus} {
		if !rwFullTools[toolName] && strings.Contains(rwFullText, toolName) {
			t.Fatalf("read-write-full prompt recommended unauthorized tool %q (tools/list=%v):\n%s", toolName, rwFullTools, rwFullText)
		}
	}

	// 4. Read+Write consumer (only grep_knowledge in plan): includes HTTP upload + GET /api/kb/jobs/:id hint,
	// and never recommends unauthorized MCP tools (save_knowledge, get_job_status, list/search/read).
	rwHTTPTools := listTools("read-write-http-only")
	rwHTTPText, rpcErr := getPrompt("read-write-http-only", kbUsageGuidePrompt)
	if rpcErr != nil {
		t.Fatalf("read-write-http-only prompts/get failed: %+v", rpcErr)
	}
	for _, want := range []string{grepKnowledge, "POST /api/kb/documents", "GET /api/kb/jobs/:id"} {
		if !strings.Contains(rwHTTPText, want) {
			t.Fatalf("read-write-http-only prompt missing %q:\n%s", want, rwHTTPText)
		}
	}
	for _, toolName := range []string{listKnowledge, searchKnowledge, readDocument, saveKnowledge, getJobStatus} {
		if rwHTTPTools[toolName] {
			t.Fatalf("expected %q not in read-write-http-only tools/list: %v", toolName, rwHTTPTools)
		}
		if strings.Contains(rwHTTPText, toolName) {
			t.Fatalf("read-write-http-only prompt recommended unauthorized tool %q:\n%s", toolName, rwHTTPText)
		}
	}

	// 5. Unknown prompt name returns a clean JSON-RPC error even for authorized consumers.
	if _, rpcErr := getPrompt("read-write-full", "nonexistent_prompt"); rpcErr == nil || rpcErr.Code != jsonrpc.CodeInvalidParams || !strings.Contains(rpcErr.Message, "unknown prompt") {
		t.Fatalf("unknown prompt error = %+v, want CodeInvalidParams unknown prompt", rpcErr)
	}

	// 6. Cross-tenant sequential requests on the same handler must not leak registration or write hints.
	if text, err := getPrompt("read-write-full", kbUsageGuidePrompt); err != nil || !strings.Contains(text, "POST /api/kb/documents") {
		t.Fatalf("sequential rw-full failed: err=%+v text=%q", err, text)
	}
	if text, err := getPrompt("read-only", kbUsageGuidePrompt); err != nil || strings.Contains(text, "POST /api/kb/documents") {
		t.Fatalf("sequential read-only leaked write hint: err=%+v text=%q", err, text)
	}
	if names := listPrompts("no-grant"); len(names) != 0 {
		t.Fatalf("sequential no-grant leaked prompt registration: %v", names)
	}
	if _, err := getPrompt("no-grant", kbUsageGuidePrompt); err == nil {
		t.Fatal("sequential no-grant bypassed prompts/get authorization")
	}

	// 7. Batch JSON-RPC request containing prompts/list and prompts/get also succeeds with zero slots & zero ledger.
	batch := `[` +
		`{"jsonrpc":"2.0","id":10,"method":"prompts/list","params":{}},` +
		`{"jsonrpc":"2.0","id":11,"method":"prompts/get","params":{"name":"kb_usage_guide"}}` +
		`]`
	batchRec := callMCP("read-only", "2025-03-26", batch)
	var batchResp []json.RawMessage
	if err := json.Unmarshal(batchRec.Body.Bytes(), &batchResp); err != nil || len(batchResp) != 2 {
		t.Fatalf("unexpected batch prompts response: err=%v body=%s", err, batchRec.Body)
	}
	if strings.Contains(batchRec.Body.String(), `"error"`) || strings.Contains(batchRec.Body.String(), "POST /api/kb/documents") {
		t.Fatalf("unexpected batch prompts body: %s", batchRec.Body)
	}

	// 8. Verify zero concurrency slots were acquired across all prompt calls (and accounting stayed nil without panic).
	if got := slots.acquireCalls.Load(); got != 0 {
		t.Fatalf("prompts requests acquired %d consumer slots, want 0", got)
	}

	// Sanity check: tools/call on the same saturated slots DOES attempt acquisition and is rejected.
	toolRec := callMCP("read-only", "2025-11-25", `{"jsonrpc":"2.0","id":99,"method":"tools/call","params":{"name":"search_knowledge","arguments":{"query":"x"}}}`)
	if !strings.Contains(toolRec.Body.String(), "consumer_concurrency") {
		t.Fatalf("expected tools/call to hit saturated consumer slot, got: %s", toolRec.Body)
	}
	if got := slots.acquireCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 slot acquisition from tools/call, got %d", got)
	}

	// 9. Mixed 2025-03-26 JSON-RPC batch [prompts/list, prompts/get, tools/call]: prompts succeed
	// with zero slot overhead while ONLY the single tools/call acquires 1 consumer slot.
	mixedBatch := `[` +
		`{"jsonrpc":"2.0","id":20,"method":"prompts/list","params":{}},` +
		`{"jsonrpc":"2.0","id":21,"method":"prompts/get","params":{"name":"kb_usage_guide"}},` +
		`{"jsonrpc":"2.0","id":22,"method":"tools/call","params":{"name":"search_knowledge","arguments":{"query":"x"}}}` +
		`]`
	mixedRec := callMCP("read-only", "2025-03-26", mixedBatch)
	var mixedItems []struct {
		ID     int             `json:"id"`
		Result json.RawMessage `json:"result"`
		Error  *jsonrpc.Error  `json:"error"`
	}
	if err := json.Unmarshal(mixedRec.Body.Bytes(), &mixedItems); err != nil || len(mixedItems) != 3 {
		t.Fatalf("unexpected mixed batch response: err=%v body=%s", err, mixedRec.Body)
	}
	byID := make(map[int]struct {
		Result string
		Err    *jsonrpc.Error
	}, 3)
	for _, item := range mixedItems {
		byID[item.ID] = struct {
			Result string
			Err    *jsonrpc.Error
		}{Result: string(item.Result), Err: item.Error}
	}
	if byID[20].Err != nil || !strings.Contains(byID[20].Result, kbUsageGuidePrompt) {
		t.Fatalf("mixed batch id=20 prompts/list mismatch: %+v", byID[20])
	}
	if byID[21].Err != nil || !strings.Contains(byID[21].Result, "from_chunk") {
		t.Fatalf("mixed batch id=21 prompts/get mismatch: %+v", byID[21])
	}
	if byID[22].Err != nil || !strings.Contains(byID[22].Result, "consumer_concurrency") {
		t.Fatalf("mixed batch id=22 tools/call mismatch: %+v", byID[22])
	}
	if got := slots.acquireCalls.Load(); got != 2 {
		t.Fatalf("expected exactly 1 additional slot acquisition from mixed batch tools/call (total=2), got %d", got)
	}
}

type diagnosticsKnowledgeServer struct {
	pb.UnimplementedKnowledgeServer
	responses map[string]*pb.SearchResponse
}

func (s diagnosticsKnowledgeServer) Search(_ context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
	resp, ok := s.responses[req.GetQuery()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no fixture for %q", req.GetQuery())
	}
	return resp, nil
}

func TestMCPSearchKnowledgeDiagnostics(t *testing.T) {
	hit := func(truncated bool) *pb.SearchResult {
		return &pb.SearchResult{
			Chunk: &pb.DocumentChunk{
				Uri:         "kb://notes/guide.md",
				HeadingPath: "Guide",
				Text:        "Matched content.",
				PageStart:   new(uint32(1)),
				PageEnd:     new(uint32(2)),
			},
			Score:      0.9,
			HitChunk:   2,
			ChunkStart: 1,
			ChunkEnd:   3,
			Truncated:  truncated,
			VersionSeq: 4,
		}
	}

	fake := diagnosticsKnowledgeServer{
		responses: map[string]*pb.SearchResponse{
			"healthy": {
				Results:     []*pb.SearchResult{hit(false)},
				Reranked:    true,
				Diagnostics: &pb.SearchDiagnostics{Bm25Hits: 5, VecHits: 4, FusedHits: 6, Reranked: true},
			},
			"healthy-truncated": {
				Results:     []*pb.SearchResult{hit(true)},
				Reranked:    true,
				Diagnostics: &pb.SearchDiagnostics{Bm25Hits: 5, VecHits: 4, FusedHits: 6, Reranked: true},
			},
			"zero-results-empty": {
				Results:     nil,
				Reranked:    false,
				Diagnostics: &pb.SearchDiagnostics{Bm25Hits: 0, VecHits: 0, FusedHits: 0, Reranked: false, DegradeReason: ""},
			},
			"zero-results-reranked": {
				Results:     nil,
				Reranked:    true,
				Diagnostics: &pb.SearchDiagnostics{Bm25Hits: 2, VecHits: 1, FusedHits: 2, Reranked: true, DegradeReason: ""},
			},
			"zero-bm25": {
				Results:     []*pb.SearchResult{hit(false)},
				Reranked:    true,
				Diagnostics: &pb.SearchDiagnostics{Bm25Hits: 0, VecHits: 3, FusedHits: 3, Reranked: true, DegradeReason: ""},
			},
			"zero-vec": {
				Results:     []*pb.SearchResult{hit(false)},
				Reranked:    true,
				Diagnostics: &pb.SearchDiagnostics{Bm25Hits: 4, VecHits: 0, FusedHits: 4, Reranked: true, DegradeReason: ""},
			},
			"not-reranked-timeout": {
				Results:     []*pb.SearchResult{hit(false)},
				Reranked:    false,
				Diagnostics: &pb.SearchDiagnostics{Bm25Hits: 4, VecHits: 3, FusedHits: 5, Reranked: false, DegradeReason: "timeout"},
			},
			"not-reranked-truncated": {
				Results:     []*pb.SearchResult{hit(true)},
				Reranked:    false,
				Diagnostics: &pb.SearchDiagnostics{Bm25Hits: 4, VecHits: 3, FusedHits: 5, Reranked: false, DegradeReason: ""},
			},
			"not-reranked-multiline": {
				Results:     []*pb.SearchResult{hit(false)},
				Reranked:    false,
				Diagnostics: &pb.SearchDiagnostics{Bm25Hits: 4, VecHits: 3, FusedHits: 5, Reranked: false, DegradeReason: "upstream\nerror"},
			},
		},
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rpc := grpc.NewServer()
	pb.RegisterKnowledgeServer(rpc, fake)
	go func() { _ = rpc.Serve(listener) }()
	t.Cleanup(rpc.Stop)

	client, err := kb.New(listener.Addr().String(), "internal-only", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	log := slog.New(slog.DiscardHandler)
	// Mount an MCP handler directly without ledger middleware so this test runs in -short mode
	// while exercising real MCP SDK JSON-RPC serialization of Content and StructuredContent.
	mcpHandler := mcp.NewStreamableHTTPHandler(func(_ *http.Request) *mcp.Server {
		tools := knowledgeTools{client: client, log: log}
		srv := mcp.NewServer(&mcp.Implementation{Name: "capgate"}, &mcp.ServerOptions{
			Instructions: mcpServerInstructions,
			Logger:       log,
			SchemaCache:  &mcp.SchemaCache{},
		})
		tools.register(srv)
		return srv
	}, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true, Logger: log})

	httpSrv := httptest.NewServer(mcpHandler)
	t.Cleanup(httpSrv.Close)

	invokeSearch := func(query string) (string, string) {
		t.Helper()
		payload := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search_knowledge","arguments":{"query":"` + query + `"}}}`
		req := mcpPost(t.Context(), httpSrv.URL, "2025-11-25", payload)
		resp, err := httpSrv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("query %q HTTP %d: %s", query, resp.StatusCode, body)
		}
		var decoded struct {
			Result struct {
				IsError           bool                    `json:"isError"`
				Content           []struct{ Text string } `json:"content"`
				StructuredContent json.RawMessage         `json:"structuredContent"`
			} `json:"result"`
			Error *jsonrpc.Error `json:"error"`
		}
		if err := json.Unmarshal(body, &decoded); err != nil {
			t.Fatalf("unmarshal %q: %v (%s)", query, err, body)
		}
		if decoded.Error != nil || decoded.Result.IsError || len(decoded.Result.Content) != 1 {
			t.Fatalf("unexpected search response for %q: %s", query, body)
		}
		return decoded.Result.Content[0].Text, string(decoded.Result.StructuredContent)
	}

	const (
		baseHitText          = "kb://notes/guide.md#chunk-2  (Guide)  0.9\nMatched content."
		baseTruncatedHitText = baseHitText + "\nThe hit was truncated. Use read_document with uri=\"kb://notes/guide.md#chunk-2\" to read the whole chunk."
		baseEmptyText        = "No matching passages. Try a broader query or scope."
		hitJSONFalse         = `{"chunk":{"uri":"kb://notes/guide.md","heading_path":"Guide","text":"Matched content.","page_start":1,"page_end":2},"score":0.9,"hit_chunk":2,"chunk_start":1,"chunk_end":3,"truncated":false,"version_seq":4}`
		hitJSONTrue          = `{"chunk":{"uri":"kb://notes/guide.md","heading_path":"Guide","text":"Matched content.","page_start":1,"page_end":2},"score":0.9,"hit_chunk":2,"chunk_start":1,"chunk_end":3,"truncated":true,"version_seq":4}`
	)

	cases := []struct {
		name           string
		query          string
		wantText       string
		wantStructured string
	}{
		{
			name:           "healthy verbatim unchanged",
			query:          "healthy",
			wantText:       baseHitText,
			wantStructured: `{"diagnostics":{"bm25_hits":5,"vec_hits":4,"fused_hits":6,"reranked":true,"degrade_reason":""},"reranked":true,"results":[` + hitJSONFalse + `]}`,
		},
		{
			name:           "healthy truncated verbatim unchanged",
			query:          "healthy-truncated",
			wantText:       baseTruncatedHitText,
			wantStructured: `{"diagnostics":{"bm25_hits":5,"vec_hits":4,"fused_hits":6,"reranked":true,"degrade_reason":""},"reranked":true,"results":[` + hitJSONTrue + `]}`,
		},
		{
			name:           "anomaly results==0 empty degrade normalized to none",
			query:          "zero-results-empty",
			wantText:       baseEmptyText + "\n[search_diagnostics: bm25=0 vec=0 fused=0 reranked=false degrade=none]",
			wantStructured: `{"diagnostics":{"bm25_hits":0,"vec_hits":0,"fused_hits":0,"reranked":false,"degrade_reason":""},"reranked":false,"results":[]}`,
		},
		{
			name:           "anomaly results==0 even when funnel positive and reranked",
			query:          "zero-results-reranked",
			wantText:       baseEmptyText + "\n[search_diagnostics: bm25=2 vec=1 fused=2 reranked=true degrade=none]",
			wantStructured: `{"diagnostics":{"bm25_hits":2,"vec_hits":1,"fused_hits":2,"reranked":true,"degrade_reason":""},"reranked":true,"results":[]}`,
		},
		{
			name:           "anomaly bm25==0",
			query:          "zero-bm25",
			wantText:       baseHitText + "\n[search_diagnostics: bm25=0 vec=3 fused=3 reranked=true degrade=none]",
			wantStructured: `{"diagnostics":{"bm25_hits":0,"vec_hits":3,"fused_hits":3,"reranked":true,"degrade_reason":""},"reranked":true,"results":[` + hitJSONFalse + `]}`,
		},
		{
			name:           "anomaly vec==0",
			query:          "zero-vec",
			wantText:       baseHitText + "\n[search_diagnostics: bm25=4 vec=0 fused=4 reranked=true degrade=none]",
			wantStructured: `{"diagnostics":{"bm25_hits":4,"vec_hits":0,"fused_hits":4,"reranked":true,"degrade_reason":""},"reranked":true,"results":[` + hitJSONFalse + `]}`,
		},
		{
			name:           "anomaly !reranked with explicit degrade reason",
			query:          "not-reranked-timeout",
			wantText:       baseHitText + "\n[search_diagnostics: bm25=4 vec=3 fused=5 reranked=false degrade=timeout]",
			wantStructured: `{"diagnostics":{"bm25_hits":4,"vec_hits":3,"fused_hits":5,"reranked":false,"degrade_reason":"timeout"},"reranked":false,"results":[` + hitJSONFalse + `]}`,
		},
		{
			name:           "anomaly !reranked truncated with empty degrade normalized to none",
			query:          "not-reranked-truncated",
			wantText:       baseTruncatedHitText + "\n[search_diagnostics: bm25=4 vec=3 fused=5 reranked=false degrade=none]",
			wantStructured: `{"diagnostics":{"bm25_hits":4,"vec_hits":3,"fused_hits":5,"reranked":false,"degrade_reason":""},"reranked":false,"results":[` + hitJSONTrue + `]}`,
		},
		{
			name:           "anomaly !reranked multiline degrade sanitized in text only",
			query:          "not-reranked-multiline",
			wantText:       baseHitText + "\n[search_diagnostics: bm25=4 vec=3 fused=5 reranked=false degrade=upstream error]",
			wantStructured: `{"diagnostics":{"bm25_hits":4,"vec_hits":3,"fused_hits":5,"reranked":false,"degrade_reason":"upstream\nerror"},"reranked":false,"results":[` + hitJSONFalse + `]}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotText, gotStructured := invokeSearch(tc.query)
			if gotText != tc.wantText {
				t.Fatalf("text mismatch:\ngot:  %q\nwant: %q", gotText, tc.wantText)
			}
			if gotStructured != tc.wantStructured {
				t.Fatalf("structuredContent mismatch:\ngot:  %s\nwant: %s", gotStructured, tc.wantStructured)
			}
		})
	}
}
