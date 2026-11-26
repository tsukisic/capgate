package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/config"
	pb "github.com/tsukisic/gateway/internal/gen/knowledge/v1"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/observe"
	"github.com/tsukisic/gateway/internal/pg/pgtest"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/protocol/chat"
	"github.com/tsukisic/gateway/internal/protocol/ir"
	"github.com/tsukisic/gateway/internal/protocol/responses"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// upstreamEvents expands a decoded result into the events an upstream stream
// carries, so one fixture produces both streaming and non-streaming bodies.
func upstreamEvents(result ir.Result) []ir.Event {
	events := []ir.Event{{Kind: ir.EventStart}}
	for _, part := range result.Parts {
		switch part.Kind {
		case ir.PartText:
			events = append(events, ir.Event{Kind: ir.EventTextDelta, Text: part.Text})
		case ir.PartReasoning:
			events = append(events, ir.Event{Kind: ir.EventReasoningDelta, Text: part.Text})
		}
	}
	if result.Usage != nil {
		events = append(events, ir.Event{Kind: ir.EventUsage, Usage: *result.Usage})
	}
	return append(events, ir.Event{Kind: ir.EventStop, Stop: result.Stop})
}

// encodeUpstream renders one upstream response body in the upstream protocol.
func encodeUpstream(t *testing.T, upstream protocol.Protocol, result ir.Result, stream bool) []byte {
	t.Helper()
	if !stream {
		var (
			body []byte
			err  error
		)
		if upstream == protocol.ProtocolChat {
			body, err = chat.EncodeResult(result, "up-id", "real-model", 1)
		} else {
			body, err = responses.EncodeResult(result, "up-id", "real-model", 1, nil)
		}
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	var buffer bytes.Buffer
	var encode func(ir.Event) error
	var closeStream func() error
	if upstream == protocol.ProtocolChat {
		encoder := chat.NewEncoder(&buffer, "up-id", "real-model", 1)
		encode, closeStream = encoder.Encode, encoder.Close
	} else {
		encoder := responses.NewEncoder(&buffer, "up-id", "real-model", 1, nil)
		encode, closeStream = encoder.Encode, encoder.Close
	}
	for _, event := range upstreamEvents(result) {
		if err := encode(event); err != nil {
			t.Fatal(err)
		}
	}
	if err := closeStream(); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}

// newResultUpstream serves the same answer in the upstream protocol, choosing
// SSE or a whole JSON body from the request's stream flag.
func newResultUpstream(t *testing.T, upstream protocol.Protocol, result ir.Result) *httptest.Server {
	t.Helper()
	streamBody := encodeUpstream(t, upstream, result, true)
	wholeBody := encodeUpstream(t, upstream, result, false)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Stream bool `json:"stream"`
		}
		_ = json.NewDecoder(r.Body).Decode(&request)
		if request.Stream {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write(streamBody)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(wholeBody)
	}))
	t.Cleanup(server.Close)
	return server
}

// chatCapability prices a chat capability so the trace cost section is non-zero.
func chatCapability(candidates ...config.Candidate) config.Capability {
	return config.Capability{
		Name: "chat-default", Kind: config.CapabilityChat, Candidates: candidates,
		Price: &config.PriceConfig{
			Currency: "USD", InputPerMTok: new(int64(1_000_000)), OutputPerMTok: new(int64(2_000_000)),
		},
	}
}

func chatUpstreamConfig(url, upstreamProtocol string, candidates ...config.Candidate) config.Config {
	return config.Config{
		Upstreams: []config.Upstream{{
			ID: "up", BaseURL: url, Protocol: protocol.Protocol(upstreamProtocol), MaxConcurrency: 4, APIKeyEnv: "REPLAY_KEY",
		}},
		Capabilities: []config.Capability{chatCapability(candidates...)},
	}
}

func chatCandidates() config.Candidate { return config.Candidate{Upstream: "up", Model: "real-model"} }

func getTrace(t *testing.T, router http.Handler, traceID, projectID string) observe.TraceDetail {
	t.Helper()
	path := "/admin/traces/" + url.PathEscape(traceID)
	if projectID != "" {
		path += "?project_id=" + url.QueryEscape(projectID)
	}
	w := serveKB(t, router, httptest.NewRequest("GET", path, nil), http.StatusOK)
	return decodeTenantResponse[observe.TraceDetail](t, w)
}

// TestTraceCitationsAcrossProtocols checks that every entry protocol/upstream
// protocol and streaming combination extracts the same answer references, and
// that reasoning text never contributes.
func TestTraceCitationsAcrossProtocols(t *testing.T) {
	t.Setenv("REPLAY_KEY", "replay")
	db := pgtest.Open(t)
	accounting := ledger.New(db)
	log := slog.New(slog.DiscardHandler)
	cachedTokens := int64(600)
	result := ir.Result{
		Parts: []ir.Part{
			{Kind: ir.PartReasoning, Text: "思考 kb://notes/leak.md#chunk-9"},
			{Kind: ir.PartText, Text: "答案见 kb://notes/plan 2026.md#chunk-1 与 `kb://notes/two.md`。"},
		},
		Stop:  ir.StopReasonStop,
		Usage: &ir.Usage{InputTokens: 1000, OutputTokens: 20, TotalTokens: 1020, CachedTokens: &cachedTokens},
	}
	for _, upstream := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses} {
		for _, entry := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses} {
			for _, stream := range []bool{false, true} {
				name := string(upstream) + "/" + string(entry) + "/" + map[bool]string{true: "stream", false: "nonstream"}[stream]
				t.Run(name, func(t *testing.T) {
					upstreamServer := newResultUpstream(t, upstream, result)
					cfg := chatUpstreamConfig(upstreamServer.URL, string(upstream), chatCandidates())
					router := New(log, nil)
					RegisterRoutes(router, cfg, db, nil, accounting, log)
					traceID := "trace-citations-" + strings.ReplaceAll(name, "/", "-")
					endpoint, body := "/v1/chat/completions",
						`{"model":"chat-default","messages":[{"role":"user","content":"q"}],"stream":`+map[bool]string{true: "true", false: "false"}[stream]+`}`
					if entry == protocol.ProtocolResponses {
						endpoint, body = "/v1/responses",
							`{"model":"chat-default","input":"q","stream":`+map[bool]string{true: "true", false: "false"}[stream]+`}`
					}
					request := httptest.NewRequest("POST", endpoint, strings.NewReader(body))
					request.Header.Set("X-Trace-Id", traceID)
					serveKB(t, router, request, http.StatusOK)

					detail := getTrace(t, router, traceID, "")
					if len(detail.Requests) != 1 {
						t.Fatalf("requests = %+v", detail.Requests)
					}
					request0 := detail.Requests[0]
					if request0.Kind != "chat" || request0.Status != string(call.RequestOK) || request0.Cost == nil || *request0.Cost == 0 {
						t.Fatalf("request = %+v", request0)
					}
					observation := request0.Observation
					if observation == nil || observation.Kind != observe.KindLLMTurn || observation.Turn == nil {
						t.Fatalf("turn observation = %+v", observation)
					}
					if observation.Turn.Upstream != "up" || observation.Turn.Model != "real-model" {
						t.Fatalf("delivered candidate = %+v", observation.Turn)
					}
					want := []observe.CitationTrace{
						{URI: "kb://notes/plan 2026.md", Chunk: new(uint32(1)), Status: observe.StatusUndelivered},
						{URI: "kb://notes/two.md", Status: observe.StatusUndelivered},
					}
					if len(observation.Citations) != len(want) {
						t.Fatalf("citations = %+v, want %+v", observation.Citations, want)
					}
					for i, citation := range observation.Citations {
						if citation.URI != want[i].URI || citation.Status != want[i].Status ||
							(citation.Chunk == nil) != (want[i].Chunk == nil) {
							t.Fatalf("citation %d = %+v, want %+v", i, citation, want[i])
						}
					}
					if detail.Citations.Undelivered != 2 || detail.Citations.ExactChunk != 0 || detail.Citations.DocumentOnly != 0 {
						t.Fatalf("citation summary = %+v", detail.Citations)
					}
					if len(detail.Cache) != 1 || detail.Cache[0].CachedTokens != 600 || detail.Cache[0].InputTokens != 1000 ||
						detail.Cache[0].HitRate != 0.6 {
						t.Fatalf("cache = %+v", detail.Cache)
					}
					if detail.Cost.LLMCost == 0 || detail.Cost.TotalCost != detail.Cost.LLMCost {
						t.Fatalf("cost = %+v", detail.Cost)
					}
				})
			}
		}
	}
}

// TestTraceFallbackDropsFailedCitations proves that a fallback candidate's
// buffered answer never contributes references: only the delivered candidate
// reaches the observation.
func TestTraceFallbackDropsFailedCitations(t *testing.T) {
	t.Setenv("REPLAY_KEY", "replay")
	db := pgtest.Open(t)
	accounting := ledger.New(db)
	log := slog.New(slog.DiscardHandler)
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\n"))
		_, _ = w.Write([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"引用 kb://notes/broken.md#chunk-1\"}}]}\n\n"))
		// The stream ends without DONE, so this candidate never reaches the client.
	}))
	t.Cleanup(broken.Close)
	good := newResultUpstream(t, protocol.ProtocolChat, ir.Result{
		Parts: []ir.Part{{Kind: ir.PartText, Text: "好的 kb://notes/good.md#chunk-2"}},
		Stop:  ir.StopReasonStop,
	})
	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "up", BaseURL: broken.URL, Protocol: protocol.ProtocolChat, MaxConcurrency: 4, APIKeyEnv: "REPLAY_KEY"},
			{ID: "up-good", BaseURL: good.URL, Protocol: protocol.ProtocolChat, MaxConcurrency: 4, APIKeyEnv: "REPLAY_KEY"},
		},
		Capabilities: []config.Capability{chatCapability(
			config.Candidate{Upstream: "up", Model: "broken-model"},
			config.Candidate{Upstream: "up-good", Model: "real-model"},
		)},
	}
	router := New(log, nil)
	RegisterRoutes(router, cfg, db, nil, accounting, log)
	// A non-streaming cross-protocol request buffers the whole answer, so a
	// candidate that breaks mid-stream is retried and its output discarded.
	request := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"chat-default","input":"q"}`))
	request.Header.Set("X-Trace-Id", "trace-fallback")
	serveKB(t, router, request, http.StatusOK)

	detail := getTrace(t, router, "trace-fallback", "")
	if len(detail.Requests) != 1 {
		t.Fatalf("requests = %+v", detail.Requests)
	}
	request0 := detail.Requests[0]
	if request0.Status != string(call.RequestOK) || len(request0.Attempts) != 2 {
		t.Fatalf("attempts = %+v, status=%s", request0.Attempts, request0.Status)
	}
	if request0.Attempts[0].UpstreamID != "up" || request0.Attempts[1].UpstreamID != "up-good" {
		t.Fatalf("attempt order = %+v", request0.Attempts)
	}
	if request0.Observation == nil || request0.Observation.Turn == nil {
		t.Fatalf("turn observation = %+v", request0.Observation)
	}
	if request0.Observation.Turn.Upstream != "up-good" {
		t.Fatalf("observed candidate = %+v", request0.Observation.Turn)
	}
	citations := request0.Observation.Turn.Citations
	if len(citations) != 1 || citations[0].URI != "kb://notes/good.md" {
		t.Fatalf("citations = %+v", citations)
	}
}

// TestTraceJointMCPAndV1Aggregation covers one trace that spans a batched MCP
// POST and a model turn, then the admin aggregate over both.
func TestTraceJointMCPAndV1Aggregation(t *testing.T) {
	t.Setenv("REPLAY_KEY", "replay")
	db := pgtest.Open(t)
	accounting := ledger.New(db)
	log := slog.New(slog.DiscardHandler)
	knowledge, _ := mountKnowledgeServer(t, jointKnowledge{})
	upstream := newResultUpstream(t, protocol.ProtocolChat, ir.Result{
		Parts: []ir.Part{{Kind: ir.PartText, Text: "依据 kb://notes/plan.md#chunk-1、kb://notes/plan.md 与 kb://notes/other.md#chunk-0。"}},
		Stop:  ir.StopReasonStop,
		Usage: &ir.Usage{InputTokens: 100, OutputTokens: 10, TotalTokens: 110},
	})
	cfg := chatUpstreamConfig(upstream.URL, string(protocol.ProtocolChat), chatCandidates())
	router := New(log, nil)
	RegisterRoutes(router, cfg, db, knowledge, accounting, log)
	const traceID = "trace-joint"

	// One POST carrying three tools/call messages: a search, its duplicate and a grep.
	batch := `[` +
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search_knowledge","arguments":{"query":"Deploy  Plan","scope":"notes/"}}},` +
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"search_knowledge","arguments":{"query":"deploy plan","scope":"notes/"}}},` +
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"grep_knowledge","arguments":{"pattern":"ERR"}}}` +
		`]`
	request := mcpPost(t.Context(), "/mcp", "2025-03-26", batch)
	request.Header.Set("X-Trace-Id", traceID)
	w := serveKB(t, router, request, http.StatusOK)
	if !strings.Contains(w.Body.String(), `"id":1`) || !strings.Contains(w.Body.String(), `"id":3`) {
		t.Fatalf("batch response: %s", w.Body)
	}

	chatRequest := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(
		`{"model":"chat-default","messages":[{"role":"user","content":"q"}]}`))
	chatRequest.Header.Set("X-Trace-Id", traceID)
	serveKB(t, router, chatRequest, http.StatusOK)

	detail := getTrace(t, router, traceID, "")
	if len(detail.Requests) != 4 {
		t.Fatalf("requests = %+v", detail.Requests)
	}
	toolCalls := make(map[string]bool)
	searches := 0
	for _, request := range detail.Requests[:3] {
		if request.Kind != "tool" || request.Status != string(call.RequestOK) || request.Observation == nil {
			t.Fatalf("tool request = %+v", request)
		}
		if request.ToolCallID == nil || *request.ToolCallID == "" || toolCalls[*request.ToolCallID] {
			t.Fatalf("tool call ids must be unique per call: %+v", request.ToolCallID)
		}
		toolCalls[*request.ToolCallID] = true
		switch request.Observation.Kind {
		case observe.KindKBSearch:
			searches++
			search := request.Observation.Search
			if search == nil || search.ToolCallID != *request.ToolCallID || search.QueryHash != observe.QueryHash("deploy plan") {
				t.Fatalf("search observation = %+v", search)
			}
			if len(search.Delivered) != 1 || search.Delivered[0].URI != "kb://notes/plan.md" ||
				search.Delivered[0].ChunkStart != 0 || search.Delivered[0].ChunkEnd != 2 ||
				search.Diagnostics == nil || !search.Diagnostics.Reranked {
				t.Fatalf("search delivery = %+v", search)
			}
		case observe.KindKBTool:
			tool := request.Observation.Tool
			if tool == nil || tool.ToolCallID != *request.ToolCallID || len(tool.Delivered) != 1 ||
				tool.Delivered[0].URI != "kb://notes/runbook.md" || tool.Delivered[0].ChunkStart != 3 {
				t.Fatalf("tool observation = %+v", tool)
			}
		default:
			t.Fatalf("unexpected observation kind %q", request.Observation.Kind)
		}
	}
	if searches != 2 {
		t.Fatalf("search calls = %d", searches)
	}

	turn := detail.Requests[3]
	if turn.Observation == nil || turn.Observation.Kind != observe.KindLLMTurn {
		t.Fatalf("turn observation = %+v", turn.Observation)
	}
	wantStatuses := []string{observe.StatusExactChunk, observe.StatusDocumentOnly, observe.StatusUndelivered}
	if len(turn.Observation.Citations) != len(wantStatuses) {
		t.Fatalf("citations = %+v", turn.Observation.Citations)
	}
	for i, citation := range turn.Observation.Citations {
		if citation.Status != wantStatuses[i] {
			t.Fatalf("citation %d = %+v, want %s", i, citation, wantStatuses[i])
		}
	}
	if detail.Retrieval.SearchCalls != 2 || detail.Retrieval.DuplicateSearches != 1 ||
		detail.Retrieval.RerankedCalls != 2 || detail.Retrieval.DegradedCalls != 0 ||
		detail.Retrieval.DeliveredHandles != 3 {
		t.Fatalf("retrieval = %+v", detail.Retrieval)
	}
	if detail.Citations != (observe.TraceCitations{
		Total: 3, ExactChunk: 1, DocumentOnly: 1, Undelivered: 1,
		TraceableRate: 0.6667, ExactChunkRate: 0.3333, UndeliveredRate: 0.3333,
	}) {
		t.Fatalf("citations = %+v", detail.Citations)
	}
	if len(detail.Cache) != 1 || detail.Cache[0].Turns != 1 || detail.Cache[0].MissingTurns != 1 {
		t.Fatalf("cache = %+v", detail.Cache)
	}
	if detail.Cost.LLMCost == 0 || detail.Cost.RetrievalSubcallCost != 0 || detail.Cost.TotalCost != detail.Cost.LLMCost {
		t.Fatalf("cost = %+v", detail.Cost)
	}

	// Project isolation and invalid requests.
	crossProject := serveKB(t, router, httptest.NewRequest("GET", "/admin/traces/trace-missing", nil), http.StatusNotFound)
	if !strings.Contains(crossProject.Body.String(), "trace not found") {
		t.Fatalf("missing trace: %s", crossProject.Body)
	}
	serveKB(t, router, httptest.NewRequest("GET", "/admin/traces/x?project=", nil), http.StatusBadRequest)
	serveKB(t, router, httptest.NewRequest("GET", "/admin/traces/x?project_id=", nil), http.StatusBadRequest)
	serveKB(t, router, httptest.NewRequest("GET", "/admin/traces/x?project_id=a&project_id=b", nil), http.StatusBadRequest)
}

// jointKnowledge answers searches, greps and reads for the trace tests.
type jointKnowledge struct {
	pb.UnimplementedKnowledgeServer
}

func (jointKnowledge) Search(_ context.Context, _ *pb.SearchRequest) (*pb.SearchResponse, error) {
	return traceSearchResults(), nil
}

func (jointKnowledge) Grep(_ context.Context, _ *pb.GrepRequest) (*pb.GrepResponse, error) {
	return &pb.GrepResponse{Matches: []*pb.GrepMatch{{
		Uri: "kb://notes/runbook.md", HitChunk: 3, Line: "ERR_42", VersionSeq: 1,
	}}}, nil
}

func (jointKnowledge) Read(_ context.Context, req *pb.ReadRequest) (*pb.ReadResponse, error) {
	return &pb.ReadResponse{
		Chunks:    []*pb.DocumentChunk{{Uri: req.GetUri(), Text: "全文"}},
		NextChunk: new(uint32(1)), VersionSeq: 1,
	}, nil
}

func (jointKnowledge) GetJob(_ context.Context, req *pb.GetJobRequest) (*pb.GetJobResponse, error) {
	switch req.GetJobId() {
	case "job-alpha":
		return &pb.GetJobResponse{JobId: "job-alpha", State: pb.JobState_JOB_STATE_DONE, VersionSeq: 1}, nil
	}
	return nil, status.Error(codes.NotFound, "job not found")
}

func traceSearchResults() *pb.SearchResponse {
	return &pb.SearchResponse{
		Results: []*pb.SearchResult{{
			Chunk: &pb.DocumentChunk{Uri: "kb://notes/plan.md", HeadingPath: "设计", Text: "段落"},
			Score: 0.5, HitChunk: 1, ChunkStart: 0, ChunkEnd: 2, VersionSeq: 1,
		}},
		Diagnostics: &pb.SearchDiagnostics{Bm25Hits: 3, VecHits: 2, FusedHits: 4, Reranked: true},
	}
}

// TestMCPJobStatusACL checks that get_job_status follows plan capability and
// grant filtering and reports knowledge service failures as tool errors.
func TestMCPJobStatusACL(t *testing.T) {
	const adminToken = "admin-secret"
	const serviceToken = "kb-service-secret"
	_, priv := mustTestEd25519(t)
	db := pgtest.Open(t)
	accounting := ledger.New(db)
	log := slog.New(slog.DiscardHandler)
	knowledge, _ := mountKnowledgeServer(t, jointKnowledge{})
	cfg := config.Config{}
	cfg.Auth.Mode = config.AuthAPIKey
	cfg.Auth.AdminToken = adminToken
	cfg.Auth.KBServiceToken = serviceToken
	cfg.Auth.Delegation.KeyID = "k1"
	cfg.Auth.Delegation.PrivateKey = priv
	router := New(log, nil)
	RegisterRoutes(router, cfg, db, knowledge, accounting, log)

	manage := func(method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		request := httptest.NewRequest(method, "/admin"+path, strings.NewReader(body))
		request.Header.Set("Authorization", "Bearer "+adminToken)
		return serveKB(t, router, request, want)
	}
	manage("POST", "/projects", `{"id":"alpha","name":"Alpha"}`, http.StatusCreated)
	manage("POST", "/projects", `{"id":"beta","name":"Beta"}`, http.StatusCreated)
	const plan = `"capabilities":{"get_job_status":{},"search_knowledge":{}},"max_concurrency":2,"enforce_balance":false`
	manage("POST", "/plans", `{"id":"plan-jobs","project_id":"alpha","name":"Jobs",`+plan+`}`, http.StatusCreated)
	manage("POST", "/plans", `{"id":"plan-none","project_id":"beta","name":"None","capabilities":{},"max_concurrency":2,"enforce_balance":false}`, http.StatusCreated)
	manage("POST", "/consumers", `{"id":"alice","name":"Alice","project_id":"alpha","plan_id":"plan-jobs","kind":"end_user"}`, http.StatusCreated)
	manage("POST", "/consumers", `{"id":"bob","name":"Bob","project_id":"beta","plan_id":"plan-none"}`, http.StatusCreated)
	manage("POST", "/consumers/alice/grants", `{"mode":"write","prefix":"notes/"}`, http.StatusCreated)

	issue := func(consumer string) string {
		t.Helper()
		return decodeTenantResponse[struct{ Key string }](t, manage("POST", "/consumers/"+consumer+"/keys", "", http.StatusCreated)).Key
	}
	alice, bob := issue("alice"), issue("bob")

	tools := func(key string) []string {
		t.Helper()
		request := mcpPost(t.Context(), "/mcp", "2025-11-25", `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`)
		request.Header.Set("Authorization", "Bearer "+key)
		list := decodeTenantResponse[struct {
			Result struct{ Tools []struct{ Name string } }
		}](t, serveKB(t, router, request, http.StatusOK))
		names := make([]string, 0, len(list.Result.Tools))
		for _, tool := range list.Result.Tools {
			names = append(names, tool.Name)
		}
		return names
	}
	callJob := func(key, args string) (bool, string, call.RequestStatus) {
		t.Helper()
		body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"get_job_status","arguments":` + args + `}}`
		request := mcpPost(t.Context(), "/mcp", "2025-11-25", body)
		request.Header.Set("Authorization", "Bearer "+key)
		w := serveKB(t, router, request, http.StatusOK)
		result := decodeTenantResponse[struct {
			Result struct {
				IsError           bool
				Content           []struct{ Text string }
				StructuredContent json.RawMessage
			}
		}](t, w).Result
		text := ""
		if len(result.Content) > 0 {
			text = result.Content[0].Text
		}
		if !result.IsError && !strings.Contains(string(result.StructuredContent), `"state":"done"`) {
			t.Fatalf("structured content = %s", result.StructuredContent)
		}
		row, _, _, err := accounting.Request(t.Context(), w.Header().Get("X-Request-Id"))
		if errors.Is(err, ledger.ErrNotFound) {
			// A call rejected before accounting has no ledger row.
			return result.IsError, text, ""
		}
		if err != nil {
			t.Fatal(err)
		}
		return result.IsError, text, row.Status
	}

	if names := tools(alice); !slices.Contains(names, "get_job_status") {
		t.Fatalf("alice tools = %v", names)
	}
	if names := tools(bob); slices.Contains(names, "get_job_status") {
		t.Fatalf("bob tools = %v", names)
	}
	isError, text, state := callJob(alice, `{"job_id":"job-alpha"}`)
	if isError || !strings.Contains(text, "is done (version 1).") || state != call.RequestOK {
		t.Fatalf("alice job: isError=%t text=%q state=%s", isError, text, state)
	}
	isError, text, state = callJob(alice, `{"job_id":"job-beta"}`)
	if !isError || !strings.Contains(text, "Job not found") || state != call.RequestRejected {
		t.Fatalf("cross-project job: isError=%t text=%q state=%s", isError, text, state)
	}
	if isError, text, _ = callJob(alice, `{"job_id":""}`); !isError || !strings.Contains(text, "arguments") {
		t.Fatalf("empty job id: isError=%t text=%q", isError, text)
	}
	isError, text, _ = callJob(bob, `{"job_id":"job-alpha"}`)
	if !isError || !strings.Contains(text, "consumer plan and grants") {
		t.Fatalf("bob job: isError=%t text=%q", isError, text)
	}

	// A trace that spans two projects needs an explicit project_id.
	if err := accounting.Start(t.Context(), call.Call{ID: "alpha-request", Capability: "chat", StartedAt: time.Now()},
		identity.Principal{ProjectID: "alpha", ConsumerID: "alice"}, "", "shared-trace"); err != nil {
		t.Fatal(err)
	}
	if err := accounting.Start(t.Context(), call.Call{ID: "beta-request", Capability: "chat", StartedAt: time.Now()},
		identity.Principal{ProjectID: "beta", ConsumerID: "bob"}, "", "shared-trace"); err != nil {
		t.Fatal(err)
	}
	trace := func(path string, want int) *httptest.ResponseRecorder {
		t.Helper()
		request := httptest.NewRequest("GET", path, nil)
		request.Header.Set("Authorization", "Bearer "+adminToken)
		return serveKB(t, router, request, want)
	}
	ambiguous := trace("/admin/traces/shared-trace", http.StatusBadRequest)
	if !strings.Contains(ambiguous.Body.String(), "project_id") {
		t.Fatalf("ambiguous trace: %s", ambiguous.Body)
	}
	if body := trace("/admin/traces/shared-trace?project_id=beta", http.StatusOK).Body.String(); !strings.Contains(body, "beta-request") ||
		strings.Contains(body, "alpha-request") {
		t.Fatalf("beta trace: %s", body)
	}
	trace("/admin/traces/shared-trace?project_id=alpha&project_id=beta", http.StatusBadRequest)
}

func TestSingleUserServiceCallbackInheritsParentTraceID(t *testing.T) {
	db := pgtest.Open(t)
	accounting := ledger.New(db)
	log := slog.New(slog.DiscardHandler)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/embeddings":
			_, _ = w.Write([]byte(`{"object":"list","model":"BAAI/bge-m3","data":[{"index":0,"embedding":[1,0]}],"usage":{"prompt_tokens":10,"total_tokens":10}}`))
		case "/rerank":
			_, _ = w.Write([]byte(`{"model":"BAAI/bge-reranker-v2-m3","results":[{"index":0,"relevance_score":0.9}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "bge", BaseURL: upstream.URL, Protocol: protocol.ProtocolEmbedding, MaxConcurrency: 2},
			{ID: "bge-rerank", BaseURL: upstream.URL, Protocol: protocol.ProtocolRerank, MaxConcurrency: 2},
		},
		Capabilities: []config.Capability{
			{
				Name: "embed-default", Kind: config.CapabilityEmbedding,
				Price:      &config.PriceConfig{Currency: "CNY", InputPerMTok: new(int64(1_000_000))},
				Candidates: []config.Candidate{{Upstream: "bge", Model: "BAAI/bge-m3"}},
			},
			{
				Name: "rerank-default", Kind: config.CapabilityRerank,
				Price:      &config.PriceConfig{Currency: "CNY", PerCall: new(int64(250))},
				Candidates: []config.Candidate{{Upstream: "bge-rerank", Model: "BAAI/bge-reranker-v2-m3"}},
			},
		},
	}
	cfg.Auth.Mode = config.AuthSingleUser
	cfg.Auth.KBServiceToken = "kb-svc-secret"
	router := New(log, nil)
	RegisterRoutes(router, cfg, db, nil, accounting, log)

	parent := call.Call{ID: "parent-tool-req", Capability: "search_knowledge", StartedAt: time.Now()}
	if err := accounting.StartTool(t.Context(), parent, identity.Principal{
		ProjectID: "default", ConsumerID: "me", CallerID: "me", Kind: identity.KindClient,
	}, "test-client", "trace-single-subcall"); err != nil {
		t.Fatal(err)
	}
	if err := accounting.FinishWithoutAttempts(parent, call.RequestOK, time.Now()); err != nil {
		t.Fatal(err)
	}

	callSub := func(path, body string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer kb-svc-secret")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Parent-Request-Id", parent.ID)
		serveKB(t, router, req, http.StatusOK)
	}
	callSub("/v1/embeddings", `{"model":"embed-default","input":["hello"]}`)
	callSub("/v1/rerank", `{"model":"rerank-default","query":"hello","documents":["doc"]}`)

	w := serveKB(t, router, httptest.NewRequest(http.MethodGet, "/admin/traces/trace-single-subcall", nil), http.StatusOK)
	var detail observe.TraceDetail
	if err := json.Unmarshal(w.Body.Bytes(), &detail); err != nil {
		t.Fatal(err)
	}
	if len(detail.Requests) != 3 {
		t.Fatalf("requests = %d, want 3 (parent + embedding + rerank): %s", len(detail.Requests), w.Body)
	}
	if detail.Cost.RetrievalSubcallCost != 260 || detail.Cost.TotalCost != 260 {
		t.Fatalf("cost = %+v, want retrieval_subcall_cost=260", detail.Cost)
	}
}
