package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/capgate/internal/call"
	pb "github.com/tsukisic/capgate/internal/gen/knowledge/v1"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/observe"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/tools/kb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type mcpTestKnowledge struct {
	testKnowledge
	started chan string
	stopped chan error
}

func (s mcpTestKnowledge) Search(ctx context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
	if err := checkKBContext(ctx); err != nil {
		return nil, err
	}
	if project, consumer, err := s.accounting.Owner(ctx, req.ParentRequestId); err != nil || project != "default" || consumer != "me" {
		return nil, status.Error(codes.Internal, "search parent missing")
	}
	switch req.Query {
	case "reranked":
		return &pb.SearchResponse{
			Reranked:    true,
			Diagnostics: &pb.SearchDiagnostics{Bm25Hits: 2, VecHits: 1, FusedHits: 2, Reranked: true},
		}, nil
	case "slow":
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	case "cancel":
		s.started <- req.ParentRequestId
		<-ctx.Done()
		s.stopped <- ctx.Err()
		return nil, status.FromContextError(ctx.Err()).Err()
	case "busy":
		return nil, status.Error(codes.ResourceExhausted, "query embedding busy; retry the search")
	case "empty":
		return &pb.SearchResponse{}, nil
	}
	if req.Query != "indexing" || req.GetScope() != "notes/" || req.GetTopK() != 3 || !slices.Equal(req.Tags, []string{"design"}) {
		return nil, status.Error(codes.InvalidArgument, "unexpected search arguments")
	}
	return &pb.SearchResponse{
		Results: []*pb.SearchResult{{
			Chunk: &pb.DocumentChunk{
				Uri: "kb://" + testKBPath, HeadingPath: "设计", Text: "Index…", PageStart: new(uint32(2)), PageEnd: new(uint32(3)),
			},
			Score: 0.25, HitChunk: 3, ChunkStart: 2, ChunkEnd: 4, Truncated: true, VersionSeq: 2,
		}},
		Diagnostics: &pb.SearchDiagnostics{
			Bm25Hits: 4, VecHits: 3, FusedHits: 5, Reranked: false, DegradeReason: "unconfigured",
		},
	}, nil
}

func (s mcpTestKnowledge) Grep(ctx context.Context, req *pb.GrepRequest) (*pb.GrepResponse, error) {
	if err := checkKBContext(ctx); err != nil {
		return nil, err
	}
	if req.Pattern != "ERR_[0-9]+" || req.GetScope() != "notes/" || !req.Regex {
		return nil, status.Error(codes.InvalidArgument, "unexpected grep arguments")
	}
	return &pb.GrepResponse{Matches: []*pb.GrepMatch{{
		Uri: "kb://" + testKBPath, HitChunk: 3, Line: "ERR_42", VersionSeq: 2,
	}}}, nil
}

func (s mcpTestKnowledge) Read(ctx context.Context, req *pb.ReadRequest) (*pb.ReadResponse, error) {
	if err := checkKBContext(ctx); err != nil {
		return nil, err
	}
	if req.Uri != "kb://"+testKBPath {
		return nil, status.Error(codes.InvalidArgument, "unexpected read arguments")
	}
	if req.GetVersionSeq() == 1 {
		return nil, status.Error(codes.FailedPrecondition, "document changed to version 2; read again from chunk 0")
	}
	if req.GetOutline() {
		if req.GetFromChunk() == 99 {
			// Simulate an older KB service that ignores outline=true and returns chunks.
			return &pb.ReadResponse{
				Chunks:     []*pb.DocumentChunk{{Uri: req.Uri, HeadingPath: "设计", Text: "Legacy chunk"}},
				VersionSeq: 2,
			}, nil
		}
		return &pb.ReadResponse{
			VersionSeq: 2,
			NextChunk:  new(uint32(5)),
			Outline: []*pb.OutlineEntry{
				{HeadingPath: "概览", ChunkStart: 0, ChunkEnd: 1, PageStart: new(uint32(1)), PageEnd: new(uint32(1))},
				{HeadingPath: "概览 > 设计", ChunkStart: 2, ChunkEnd: 4, PageStart: new(uint32(2)), PageEnd: new(uint32(3))},
			},
		}, nil
	}
	if req.GetMaxChars() != 64 {
		return nil, status.Error(codes.InvalidArgument, "unexpected read arguments")
	}
	if req.GetVersionSeq() != 2 || (req.GetFromChunk() != 3 && (req.FromChunk == nil || req.GetFromChunk() != 0)) {
		return nil, status.Error(codes.InvalidArgument, "unexpected continuation")
	}
	return &pb.ReadResponse{
		Chunks:    []*pb.DocumentChunk{{Uri: req.Uri, HeadingPath: "设计", Text: "Full chunk"}},
		NextChunk: new(req.GetFromChunk() + 1), VersionSeq: 2,
	}, nil
}

func (s mcpTestKnowledge) GetJob(ctx context.Context, req *pb.GetJobRequest) (*pb.GetJobResponse, error) {
	if err := checkKBContext(ctx); err != nil {
		return nil, err
	}
	switch req.GetJobId() {
	case testKBJob:
		return &pb.GetJobResponse{
			JobId: testKBJob, State: pb.JobState_JOB_STATE_DONE, VersionSeq: 2, ScannedPageCount: new(uint32(3)),
		}, nil
	case "failed-job":
		return &pb.GetJobResponse{JobId: "failed-job", State: pb.JobState_JOB_STATE_FAILED, Error: "parse failed"}, nil
	case "running-job":
		return &pb.GetJobResponse{JobId: "running-job", State: pb.JobState_JOB_STATE_RUNNING}, nil
	}
	return nil, status.Error(codes.NotFound, "job not found")
}

func (s mcpTestKnowledge) CreateDocument(stream pb.Knowledge_CreateDocumentServer) error {
	ctx := stream.Context()
	if err := checkKBContext(ctx); err != nil {
		return err
	}
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	m := first.GetMetadata()
	if m.GetPath() != testKBPath || m.GetContentType() != "text/markdown; charset=utf-8" || !slices.Equal(m.GetTags(), []string{"design"}) {
		return status.Error(codes.InvalidArgument, "invalid Markdown metadata")
	}
	if project, consumer, err := s.accounting.Owner(ctx, m.GetParentRequestId()); err != nil || project != "default" || consumer != "me" || m.GetConsumerId() != consumer {
		return status.Error(codes.Internal, "save parent missing")
	}
	var content strings.Builder
	for {
		frame, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		content.Write(frame.GetData())
	}
	if content.String() != "# 设计\n检索用例" && content.String() != strings.Repeat("a", 5<<20) {
		return status.Error(codes.InvalidArgument, "invalid Markdown data")
	}
	s.uploads <- m
	return stream.SendAndClose(&pb.CreateDocumentResponse{JobId: testKBJob})
}

const mcpAccept = "application/json, text/event-stream"

func mcpPost(ctx context.Context, url, version, body string) *http.Request {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		panic(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", mcpAccept)
	req.Header.Set("MCP-Protocol-Version", version)
	req.Header.Set("Authorization", "Bearer door")
	return req
}

func TestMCPKnowledge(t *testing.T) {
	accounting := ledger.New(pgtest.Open(t))
	base := testKnowledge{accounting: accounting, uploads: make(chan *pb.CreateDocumentMetadata, 1)}
	fake := mcpTestKnowledge{
		testKnowledge: base,
		started:       make(chan string, 1),
		stopped:       make(chan error, 1),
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
	m := metrics.New()
	router := NewWithMetrics(log, nil, m)
	recorder := observe.NewRecorder(accounting.DB(), log)
	registerMCP(router.Group("/mcp", Authenticate(testStaticResolver{StaticToken: "door"})), client, accounting, log, nil, nil, recorder, m)
	ctx := t.Context()
	const listBody = `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`
	post := func(body, auth string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := mcpPost(ctx, "/mcp", "2025-11-25", body)
		req.Header.Set("Authorization", auth)
		req.Header.Set("X-Client", "mcp-test")
		req.Header.Set("X-Trace-Id", "mcp-trace")
		return serveKB(t, router, req, want)
	}
	for _, auth := range []string{"", "Bearer wrong", "Bearer internal-only"} {
		post(listBody, auth, http.StatusUnauthorized)
	}
	req := mcpPost(ctx, "/mcp", "2025-11-25", listBody)
	req.Header.Set("Accept", "application/json")
	serveKB(t, router, req, http.StatusBadRequest)
	initRec := post(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`,
		"Bearer door", http.StatusOK)
	var initResp struct {
		Result struct {
			Instructions string `json:"instructions"`
		} `json:"result"`
	}
	if err := json.Unmarshal(initRec.Body.Bytes(), &initResp); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(initResp.Result.Instructions, "outline=true") ||
		!strings.Contains(initResp.Result.Instructions, "kb://<path>#chunk-N") ||
		!strings.Contains(initResp.Result.Instructions, "POST /api/kb/documents") ||
		!strings.Contains(initResp.Result.Instructions, "get_job_status") {
		t.Fatalf("unexpected initialize instructions: %q", initResp.Result.Instructions)
	}
	w := post(listBody, "Bearer door", http.StatusOK)
	var listing struct {
		Result mcp.ListToolsResult
	}
	if err := json.Unmarshal(w.Body.Bytes(), &listing); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tool := range listing.Result.Tools {
		names = append(names, tool.Name)
		if tool.Name == "save_knowledge" {
			if tool.Annotations == nil || tool.Annotations.ReadOnlyHint || tool.Annotations.OpenWorldHint == nil || *tool.Annotations.OpenWorldHint {
				t.Fatalf("unexpected save_knowledge annotations: %+v", tool.Annotations)
			}
			continue
		}
		if tool.Annotations == nil || !tool.Annotations.ReadOnlyHint || !tool.Annotations.IdempotentHint ||
			tool.Annotations.DestructiveHint == nil || *tool.Annotations.DestructiveHint ||
			tool.Annotations.OpenWorldHint == nil || *tool.Annotations.OpenWorldHint {
			t.Fatalf("incomplete read-only annotations on %s: %+v", tool.Name, tool.Annotations)
		}
	}
	if !slices.Equal(names, []string{"get_job_status", "grep_knowledge", "list_knowledge", "read_document", "save_knowledge", "search_knowledge"}) {
		t.Fatalf("unexpected tools: %v", names)
	}
	if _, _, _, err := accounting.Request(ctx, w.Header().Get("X-Request-Id")); !errors.Is(err, ledger.ErrNotFound) {
		t.Fatalf("tools/list ledger lookup: %v", err)
	}
	promptsListRec := post(`{"jsonrpc":"2.0","id":1,"method":"prompts/list","params":{}}`, "Bearer door", http.StatusOK)
	if !strings.Contains(promptsListRec.Body.String(), `"name":"kb_usage_guide"`) {
		t.Fatalf("unexpected prompts/list response: %s", promptsListRec.Body)
	}
	if _, _, _, err := accounting.Request(ctx, promptsListRec.Header().Get("X-Request-Id")); !errors.Is(err, ledger.ErrNotFound) {
		t.Fatalf("prompts/list ledger lookup: %v", err)
	}
	promptsGetRec := post(`{"jsonrpc":"2.0","id":1,"method":"prompts/get","params":{"name":"kb_usage_guide"}}`, "Bearer door", http.StatusOK)
	if !strings.Contains(promptsGetRec.Body.String(), "bm25=0") {
		t.Fatalf("unexpected prompts/get response: %s", promptsGetRec.Body)
	}
	if _, _, _, err := accounting.Request(ctx, promptsGetRec.Header().Get("X-Request-Id")); !errors.Is(err, ledger.ErrNotFound) {
		t.Fatalf("prompts/get ledger lookup: %v", err)
	}

	assertCall := func(name, args string, want call.RequestStatus, text string, structured ...string) (string, string) {
		t.Helper()
		w := post(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"`+name+`","arguments":`+args+`}}`, "Bearer door", http.StatusOK)
		var response struct {
			Result struct {
				IsError           bool
				Content           []struct{ Text string }
				StructuredContent json.RawMessage
			}
			Error *struct{ Message string }
		}
		if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
			t.Fatal(err)
		}
		if name == "unknown" {
			if response.Error == nil || !strings.Contains(response.Error.Message, "unknown tool") {
				t.Fatalf("expected SDK tool lookup error: %s", w.Body)
			}
		} else if response.Error != nil || response.Result.IsError != (want != call.RequestOK) ||
			len(response.Result.Content) != 1 || !strings.Contains(response.Result.Content[0].Text, text) {
			t.Fatalf("unexpected %s result: %s", name, w.Body)
		}
		for _, fragment := range structured {
			if !strings.Contains(string(response.Result.StructuredContent), fragment) {
				t.Fatalf("missing %q in %s", fragment, response.Result.StructuredContent)
			}
		}
		id := w.Header().Get("X-Request-Id")
		row, attempts, _, err := accounting.Request(ctx, id)
		if err != nil || row.Kind != "tool" || row.Capability != name || row.Status != want ||
			row.ProtocolIn == nil || *row.ProtocolIn != protocol.ProtocolMCP || row.FinishedAt == nil ||
			row.ProjectID != "default" || row.ConsumerID != "me" || row.CallerID != "me" || len(attempts) != 0 ||
			row.Client == nil || *row.Client != "mcp-test" || row.TraceID == nil || *row.TraceID != "mcp-trace" {
			t.Fatalf("unexpected tool request: %+v, attempts=%+v, error=%v", row, attempts, err)
		}
		var resultText string
		if len(response.Result.Content) == 1 {
			resultText = response.Result.Content[0].Text
		}
		return id, resultText
	}
	const uri = `kb://` + testKBPath
	readArgs := `{"uri":"` + uri + `#chunk-3","max_chars":64,"version_seq":2}`
	cases := []struct {
		name, args, invalidArgs, text string
		structured                    []string
	}{
		{"search_knowledge", `{"query":"indexing","scope":"notes/","tags":["design"],"top_k":3}`, `{"query":3}`,
			"[search_diagnostics: bm25=4 vec=3 fused=5 reranked=false degrade=unconfigured]", []string{
				`"page_start":2`, `"hit_chunk":3`, `"chunk_start":2`, `"chunk_end":4`, `"truncated":true`, `"version_seq":2`,
				`{"diagnostics":{"bm25_hits":4,"vec_hits":3,"fused_hits":5,"reranked":false,"degrade_reason":"unconfigured"},"reranked":false,"results":[`,
			}},
		{"grep_knowledge", `{"pattern":"ERR_[0-9]+","scope":"notes/","regex":true}`, `{}`,
			uri + "#chunk-3  ERR_42", []string{`"line":"ERR_42"`, `"version_seq":2`}},
		{"read_document", readArgs, `{"uri":"` + uri + `#chunk--1","from_chunk":0}`,
			"from_chunk=4, version_seq=2", []string{`"text":"Full chunk"`, `"next_chunk":4`, `"page_start":null`}},
		{"list_knowledge", `{"prefix":"notes/","tags":["architecture","design"]}`, `{"prefix":".."}`,
			"notes/sub/", []string{`"updated_at":"2026-01-01T00:00:00Z"`, `"active_scanned_page_count":null`, `"latest_job_state":"failed"`}},
		{"save_knowledge", `{"path":"` + testKBPath + `","tags":["design"],"content":"# 设计\n检索用例"}`, `{"path":"note.md"}`,
			"searchable once indexing completes", []string{`"job_id":"` + testKBJob + `"`}},
		{"get_job_status", `{"job_id":"` + testKBJob + `"}`, `{"job_id":""}`,
			"is done (version 2). Scanned pages: 3.", []string{
				`{"error":"","job_id":"` + testKBJob + `","scanned_page_count":3,"state":"done","version_seq":2}`,
			}},
	}
	for _, tc := range cases {
		id, _ := assertCall(tc.name, tc.args, call.RequestOK, tc.text, tc.structured...)
		if tc.name == "save_knowledge" && (<-fake.uploads).ParentRequestId != id {
			t.Fatal("save metadata did not carry the tool request ID")
		}
		assertCall(tc.name, tc.invalidArgs, call.RequestRejected, "arguments")
	}
	markdownArgs := func(size int) string {
		return `{"path":"` + testKBPath + `","tags":["design"],"content":"` + strings.Repeat("a", size) + `"}`
	}
	assertCall("save_knowledge", markdownArgs(5<<20), call.RequestOK, "searchable once indexing completes")
	<-fake.uploads
	assertCall("save_knowledge", markdownArgs(kb.MaxMarkdownBytes+1), call.RequestRejected, "10 MiB")
	_, busyText := assertCall("search_knowledge", `{"query":"busy"}`, call.RequestRejected, "retry the search")
	if busyText != "query embedding busy; retry the search" {
		t.Fatalf("unexpected busy search error: %q", busyText)
	}
	assertCall("unknown", `{}`, call.RequestRejected, "")
	assertCall("search_knowledge", `{"query":"empty"}`, call.RequestOK, "No matching passages",
		`"results":[]`,
		`{"diagnostics":{"bm25_hits":0,"vec_hits":0,"fused_hits":0,"reranked":false,"degrade_reason":""},"reranked":false,"results":[]}`,
	)
	// Reranked searches keep the legacy field and the nested diagnostics aligned.
	assertCall("search_knowledge", `{"query":"reranked"}`, call.RequestOK, "No matching passages",
		`{"diagnostics":{"bm25_hits":2,"vec_hits":1,"fused_hits":2,"reranked":true,"degrade_reason":""},"reranked":true,"results":[]}`,
	)
	assertCall("read_document", strings.Replace(readArgs, `"max_chars"`, `"from_chunk":0,"max_chars"`, 1),
		call.RequestOK, uri+"#chunk-0", `"next_chunk":1`)
	assertCall("read_document", strings.Replace(readArgs, `"version_seq":2`, `"version_seq":1`, 1),
		call.RequestRejected, "read again from chunk 0")
	// L1 outline mode returns section-to-chunk ranges with continuation hint without recording delivered passage evidence.
	outlineReqID, _ := assertCall("read_document", `{"uri":"`+uri+`","outline":true}`,
		call.RequestOK, "Continue outline with read_document using uri=\""+uri+"\", outline=true, from_chunk=5, version_seq=2.",
		`"heading_path":"概览 \u003e 设计"`, `"chunk_start":2`, `"chunk_end":4`, `"next_chunk":5`, `"version_seq":2`,
	)
	// An older KB service ignoring outline=true and returning chunks must surface an explicit version mismatch error.
	assertCall("read_document", `{"uri":"`+uri+`","outline":true,"from_chunk":99}`,
		call.RequestUpstreamFailed, "does not implement this tool's RPC",
	)
	var obsCount int64
	if err := accounting.DB().Raw(`SELECT COUNT(*) FROM capgate.request_observations WHERE request_id = ?`, outlineReqID).Scan(&obsCount).Error; err != nil {
		t.Fatal(err)
	}
	if obsCount != 0 {
		t.Fatalf("outline call should not record delivered chunk evidence, got %d observations", obsCount)
	}
	// Verify search metrics expose rerank and degrade_reason labels.
	metricsRec := httptest.NewRecorder()
	router.ServeHTTP(metricsRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	metricsBody := metricsRec.Body.String()
	if !strings.Contains(metricsBody, `capgate_kb_search_total{degrade_reason="unconfigured",reranked="false"} 1`) ||
		!strings.Contains(metricsBody, `capgate_kb_search_total{degrade_reason="none",reranked="true"} 1`) {
		t.Fatalf("missing expected capgate_kb_search_total metrics:\n%s", metricsBody)
	}
	assertCall("search_knowledge", `{"query":"slow"}`, call.RequestUpstreamFailed, "timed out")
	assertCall("get_job_status", `{"job_id":"failed-job"}`, call.RequestOK, "is failed. Error: parse failed")
	assertCall("get_job_status", `{"job_id":"running-job"}`, call.RequestOK, "is running.", `"version_seq":null`)
	assertCall("get_job_status", `{"job_id":"missing-job"}`, call.RequestRejected, "Job not found")

	httpServer := httptest.NewServer(router)
	t.Cleanup(httpServer.Close)
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	cancelReq := mcpPost(callCtx, httpServer.URL+"/mcp", "2026-07-28",
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search_knowledge","arguments":{"query":"cancel"},"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientInfo":{"name":"test","version":"1"},"io.modelcontextprotocol/clientCapabilities":{}}}}`)
	cancelReq.Header.Set("Mcp-Method", "tools/call")
	cancelReq.Header.Set("Mcp-Name", "search_knowledge")
	httpResult := make(chan error, 1)
	go func() {
		resp, err := httpServer.Client().Do(cancelReq)
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			err = fmt.Errorf("HTTP %d: %s (%w)", resp.StatusCode, body, readErr)
		}
		httpResult <- err
	}()
	var id string
	select {
	case id = <-fake.started:
	case err := <-httpResult:
		t.Fatalf("new protocol request finished before RPC began: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("new protocol request did not reach Search")
	}
	cancel()
	if err := <-httpResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled HTTP request: %v", err)
	}
	if err := <-fake.stopped; !errors.Is(err, context.Canceled) {
		t.Fatalf("knowledge RPC did not see cancellation: %v", err)
	}
	finishDeadline := time.Now().Add(3 * time.Second)
	for {
		row, _, _, err := accounting.Request(ctx, id)
		if err != nil || time.Now().After(finishDeadline) {
			t.Fatalf("canceled tool did not settle: %+v, %v", row, err)
		}
		if row.FinishedAt != nil {
			if row.Status != call.RequestClientCanceled {
				t.Fatalf("canceled tool status = %s", row.Status)
			}
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	rpc.Stop()
	for _, tc := range cases {
		assertCall(tc.name, tc.args, call.RequestUpstreamFailed, "unavailable")
	}
}
