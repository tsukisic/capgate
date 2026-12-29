package observe

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/protocol/ir"
	"gorm.io/gorm"
)

func extractCitations(deltas ...string) []Citation {
	extractor := NewCitationExtractor()
	for _, delta := range deltas {
		extractor.Observe(ir.Event{Kind: ir.EventTextDelta, Text: delta})
	}
	return extractor.Citations()
}

func citationTexts(citations []Citation) []string {
	texts := make([]string, 0, len(citations))
	for _, citation := range citations {
		texts = append(texts, joinCitationText(citation))
	}
	return texts
}

func assertCitations(t *testing.T, got []Citation, want ...string) {
	t.Helper()
	texts := citationTexts(got)
	if len(texts) != len(want) {
		t.Fatalf("citations = %v, want %v", texts, want)
	}
	for i := range want {
		if texts[i] != want[i] {
			t.Fatalf("citations = %v, want %v", texts, want)
		}
	}
}

func TestCitationExtractor(t *testing.T) {
	cases := []struct {
		name   string
		deltas []string
		want   []string
	}{
		{"no reference", []string{"Just an answer."}, nil},
		{"whole reference", []string{"见 kb://notes/a.md#chunk-2"}, []string{"kb://notes/a.md#chunk-2"}},
		{"document only", []string{"kb://notes/a.md。"}, []string{"kb://notes/a.md"}},
		{"split path", []string{"前缀 kb://not", "es/设计 文档.md#chunk-1 后缀"}, []string{"kb://notes/设计 文档.md#chunk-1"}},
		{"split fragment", []string{"kb://notes/a.md#chu", "nk-1", "2"}, []string{"kb://notes/a.md#chunk-12"}},
		{"spaces in path", []string{"kb://runbooks/deploy plan.md"}, []string{"kb://runbooks/deploy plan.md"}},
		{"space then prose after extension", []string{"见 kb://runbooks/deploy plan.md 再继续"}, []string{"kb://runbooks/deploy plan.md"}},
		{"trailing ascii punctuation", []string{"kb://notes/a.md.,;!"}, []string{"kb://notes/a.md"}},
		{"trailing cjk punctuation", []string{"kb://notes/a.md。，；！？"}, []string{"kb://notes/a.md"}},
		{"backticks and parentheses", []string{"（`kb://notes/a.md`）"}, []string{"kb://notes/a.md"}},
		{"non chunk fragment", []string{"kb://notes/a.md#section"}, []string{"kb://notes/a.md"}},
		{"bare scheme", []string{"kb://"}, nil},
		{"deduplicate in order", []string{"kb://a.md#chunk-1 kb://b.md kb://a.md#chunk-1 kb://a.md#chunk-2"},
			[]string{"kb://a.md#chunk-1", "kb://b.md", "kb://a.md#chunk-2"}},
		{"adjacent short paths with chunk", []string{"kb://a#chunk-1kb://b#chunk-2"},
			[]string{"kb://a#chunk-1", "kb://b#chunk-2"}},
		{"short paths separated by comma", []string{"kb://a,kb://b"},
			[]string{"kb://a", "kb://b"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assertCitations(t, extractCitations(tc.deltas...), tc.want...)
		})
	}
}

// TestCitationExtractorSplitEverywhere feeds the same answer split at every byte
// boundary, which is what an upstream stream may do.
func TestCitationExtractorSplitEverywhere(t *testing.T) {
	const answer = "答案 x kb://notes/路径 文档.md#chunk-12 y"
	want := []string{"kb://notes/路径 文档.md#chunk-12"}
	for split := 0; split <= len(answer); split++ {
		assertCitations(t, extractCitations(answer[:split], answer[split:]), want...)
	}
}

func TestCitationExtractorSkipsReasoningAndToolArgs(t *testing.T) {
	extractor := NewCitationExtractor()
	extractor.Observe(ir.Event{Kind: ir.EventStart})
	extractor.Observe(ir.Event{Kind: ir.EventReasoningDelta, Text: "思考 kb://notes/leak.md#chunk-9"})
	extractor.Observe(ir.Event{Kind: ir.EventToolCallStart, Index: 0, CallID: "c", Name: "search_knowledge"})
	extractor.Observe(ir.Event{Kind: ir.EventToolArgsDelta, Index: 0, Text: `{"query":"kb://notes/args.md"}`})
	extractor.Observe(ir.Event{Kind: ir.EventTextDelta, Text: "kb://notes/own.md"})
	extractor.Observe(ir.Event{Kind: ir.EventUsage})
	assertCitations(t, extractor.Citations(), "kb://notes/own.md")
}

type requestFixture struct {
	id         string
	parent     *string
	project    string
	trace      string
	kind       string
	capability string
	status     string
	started    time.Time
	cost       int64
	input      *int64
	cached     *int64
	reasoning  *int64
	toolCall   *string
}

func insertRequest(t *testing.T, db *gorm.DB, f requestFixture) {
	t.Helper()
	capability := f.capability
	if capability == "" {
		capability = f.kind
	}
	finished := f.started.Add(time.Second)
	err := db.Exec(`INSERT INTO capgate.requests
		(id, parent_request_id, trace_id, project_id, consumer_id, caller_id, kind, capability, status,
		 started_at, finished_at, input_tokens, output_tokens, usage_status, cost, cached_tokens, reasoning_tokens, tool_call_id)
		VALUES (?, ?, ?, ?, 'me', 'me', ?, ?, ?, ?, ?, ?, 0, 'reported', ?, ?, ?, ?)`,
		f.id, f.parent, f.trace, f.project, f.kind, capability, f.status, f.started, finished,
		f.input, f.cost, f.cached, f.reasoning, f.toolCall).Error
	if err != nil {
		t.Fatal(err)
	}
}

func TestBuildTraceAggregation(t *testing.T) {
	db := pgtest.Open(t)
	recorder := NewRecorder(db, slog.New(slog.DiscardHandler))
	if recorder == nil {
		t.Fatal("recorder is nil for an open database")
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const (
		traceID = "trace-aggregate"
		project = "alpha"
	)
	toolCall := "tc-search"
	input, cached, reasoning := int64(1000), int64(600), int64(120)
	// Requests and tool delivery in time order: two identical searches, one read,
	// then two turns, then retrieval subcalls.
	insertRequest(t, db, requestFixture{id: "s1", project: project, trace: traceID, kind: "tool", status: "ok", started: base, toolCall: &toolCall})
	recorder.Record(t.Context(), "s1", KindKBSearch, &SearchPayload{
		ToolCallID: "tc-search", QueryHash: QueryHash("Deploy  plan"), Scope: "notes/",
		Diagnostics: &SearchFunnel{BM25Hits: 4, VecHits: 3, FusedHits: 5, Reranked: true},
		Delivered:   []DeliveredRange{{URI: "kb://notes/plan.md", VersionSeq: new(uint32(2)), ChunkStart: 0, ChunkEnd: 1}},
	})
	insertRequest(t, db, requestFixture{id: "s2", project: project, trace: traceID, kind: "tool", status: "ok", started: base.Add(time.Second)})
	recorder.Record(t.Context(), "s2", KindKBSearch, &SearchPayload{
		QueryHash: QueryHash("deploy plan"), Scope: "notes/",
		Diagnostics: &SearchFunnel{BM25Hits: 1, VecHits: 0, FusedHits: 1, DegradeReason: "timeout"},
		Delivered:   []DeliveredRange{{URI: "kb://notes/plan.md", ChunkStart: 0, ChunkEnd: 0}},
	})
	insertRequest(t, db, requestFixture{id: "g1", project: project, trace: traceID, kind: "tool", status: "ok", started: base.Add(2 * time.Second)})
	recorder.Record(t.Context(), "g1", KindKBTool, &ToolPayload{
		Delivered: []DeliveredRange{{URI: "kb://notes/runbook.md", ChunkStart: 3, ChunkEnd: 4}},
	})
	insertRequest(t, db, requestFixture{id: "t1", project: project, trace: traceID, kind: "chat", status: "ok", started: base.Add(3 * time.Second), cost: 100})
	recorder.Record(t.Context(), "t1", KindLLMTurn, &TurnPayload{
		Upstream: "up", Model: "m", Citations: []Citation{
			{URI: "kb://notes/plan.md", Chunk: new(uint32(1))},
			{URI: "kb://notes/plan.md"},
			{URI: "kb://notes/runbook.md", Chunk: new(uint32(3))},
			{URI: "kb://notes/plan.md", Chunk: new(uint32(9))},
			{URI: "kb://notes/other.md", Chunk: new(uint32(0))},
		},
	})
	insertRequest(t, db, requestFixture{id: "t2", project: project, trace: traceID, kind: "chat", status: "ok", started: base.Add(4 * time.Second), cost: 200, input: &input, cached: &cached, reasoning: &reasoning})
	recorder.Record(t.Context(), "t2", KindLLMTurn, &TurnPayload{Upstream: "up", Model: "m", AffinityHit: true, InToolLoop: true})
	insertRequest(t, db, requestFixture{id: "e1", parent: new("s1"), project: project, trace: traceID, kind: "embedding", capability: "embed-default", status: "ok", started: base.Add(5 * time.Second), cost: 30})
	insertRequest(t, db, requestFixture{id: "e2", parent: new("s1"), project: project, trace: traceID, kind: "rerank", capability: "rerank-default", status: "ok", started: base.Add(6 * time.Second), cost: 50})
	// An embedding child of save_knowledge is billed as ingest_subcall_cost, not retrieval_subcall_cost.
	insertRequest(t, db, requestFixture{id: "save1", project: project, trace: traceID, kind: "tool", capability: "save_knowledge", status: "ok", started: base.Add(6500 * time.Millisecond)})
	insertRequest(t, db, requestFixture{id: "e3", parent: new("save1"), project: project, trace: traceID, kind: "embedding", capability: "embed-default", status: "ok", started: base.Add(6800 * time.Millisecond), cost: 40})
	// A direct /v1/embeddings call without a parent stays in TotalCost without inflating retrieval or ingest subcall costs.
	insertRequest(t, db, requestFixture{id: "e4", project: project, trace: traceID, kind: "embedding", capability: "embed-default", status: "ok", started: base.Add(6900 * time.Millisecond), cost: 25})
	// A paid remote MCP tool call records mcp_tool observation and accumulates into tool_cost.
	remoteCallID := "tc-remote"
	insertRequest(t, db, requestFixture{id: "m1", project: project, trace: traceID, kind: "tool", capability: "ext__lookup", status: "ok", started: base.Add(6950 * time.Millisecond), cost: 75, toolCall: &remoteCallID})
	recorder.Record(t.Context(), "m1", KindMCPTool, &MCPToolPayload{
		ToolCallID: remoteCallID, Upstream: "ext", Tool: "lookup", Status: "ok", DurationMs: 42,
	})
	// A same-named trace in another project must never leak into this aggregate.
	insertRequest(t, db, requestFixture{id: "b1", project: "beta", trace: traceID, kind: "chat", status: "ok", started: base.Add(7 * time.Second), cost: 999})

	detail, err := BuildTrace(t.Context(), db, traceID, project)
	if err != nil {
		t.Fatal(err)
	}
	if detail.TraceID != traceID || detail.ProjectID != project || detail.CoverageScope != CoverageScopeDelivered {
		t.Fatalf("trace header: %+v", detail)
	}
	var ids []string
	for _, request := range detail.Requests {
		ids = append(ids, request.ID)
	}
	want := []string{"s1", "s2", "g1", "t1", "t2", "e1", "e2", "save1", "e3", "e4", "m1"}
	if len(ids) != len(want) {
		t.Fatalf("requests = %v, want %v", ids, want)
	}
	for i := range want {
		if ids[i] != want[i] {
			t.Fatalf("requests = %v, want %v", ids, want)
		}
	}

	if detail.Cost != (TraceCost{TotalCost: 520, LLMCost: 300, RetrievalSubcallCost: 80, IngestSubcallCost: 40, ToolCost: 75}) {
		t.Fatalf("cost = %+v", detail.Cost)
	}
	if detail.Retrieval.SearchCalls != 2 || detail.Retrieval.DuplicateSearches != 1 ||
		detail.Retrieval.RerankedCalls != 1 || detail.Retrieval.DegradedCalls != 1 ||
		detail.Retrieval.DeliveredHandles != 3 {
		t.Fatalf("retrieval = %+v", detail.Retrieval)
	}
	if len(detail.Cache) != 1 {
		t.Fatalf("cache = %+v", detail.Cache)
	}
	cache := detail.Cache[0]
	if cache.Upstream != "up" || cache.Model != "m" || cache.Turns != 2 || cache.ReportedTurns != 1 ||
		cache.MissingTurns != 1 || cache.InputTokens != 1000 || cache.CachedTokens != 600 ||
		cache.HitRate != 0.6 || cache.MissingRate != 0.5 {
		t.Fatalf("cache = %+v", cache)
	}
	if detail.Citations != (TraceCitations{
		Total: 5, ExactChunk: 2, DocumentOnly: 2, Undelivered: 1,
		TraceableRate: 0.8, ExactChunkRate: 0.4, UndeliveredRate: 0.2,
	}) {
		t.Fatalf("citations = %+v", detail.Citations)
	}

	turn := detail.Requests[3].Observation
	if turn == nil || turn.Kind != KindLLMTurn || turn.Turn == nil || turn.Turn.Upstream != "up" {
		t.Fatalf("turn observation = %+v", turn)
	}
	wantStatuses := []string{StatusExactChunk, StatusDocumentOnly, StatusExactChunk, StatusDocumentOnly, StatusUndelivered}
	for i, citation := range turn.Citations {
		if citation.Status != wantStatuses[i] {
			t.Fatalf("citation %d = %+v, want %s", i, citation, wantStatuses[i])
		}
	}
	search := detail.Requests[0].Observation
	if search == nil || search.Kind != KindKBSearch || search.Search == nil ||
		search.Search.QueryHash != QueryHash("deploy plan") || search.Search.Delivered[0].VersionSeq == nil ||
		*search.Search.Delivered[0].VersionSeq != 2 {
		t.Fatalf("search observation = %+v", search)
	}
	if detail.Requests[0].ToolCallID == nil || *detail.Requests[0].ToolCallID != "tc-search" {
		t.Fatalf("tool call id = %+v", detail.Requests[0])
	}
	if detail.Requests[4].ReasoningTokens == nil || *detail.Requests[4].ReasoningTokens != 120 {
		t.Fatalf("reasoning_tokens = %+v, want 120", detail.Requests[4].ReasoningTokens)
	}
	if detail.Requests[4].Observation == nil || detail.Requests[4].Observation.Turn == nil ||
		!detail.Requests[4].Observation.Turn.AffinityHit || !detail.Requests[4].Observation.Turn.InToolLoop {
		t.Fatalf("turn2 affinity/tool-loop observation = %+v", detail.Requests[4].Observation)
	}
	if detail.Requests[5].Observation != nil {
		t.Fatalf("retrieval subcall has no observation: %+v", detail.Requests[5].Observation)
	}
	remoteObs := detail.Requests[10].Observation
	if remoteObs == nil || remoteObs.Kind != KindMCPTool || remoteObs.MCPTool == nil ||
		remoteObs.MCPTool.Upstream != "ext" || remoteObs.MCPTool.Tool != "lookup" ||
		remoteObs.MCPTool.Status != "ok" || remoteObs.MCPTool.DurationMs != 42 ||
		remoteObs.MCPTool.ToolCallID != "tc-remote" {
		t.Fatalf("remote mcp_tool observation = %+v", remoteObs)
	}

	// Without project_id a trace that spans two projects must be rejected, and a
	// named project returns only its own requests.
	if _, err := BuildTrace(t.Context(), db, traceID, ""); !errors.Is(err, ErrAmbiguousProject) {
		t.Fatalf("cross-project trace: %v", err)
	}
	beta, err := BuildTrace(t.Context(), db, traceID, "beta")
	if err != nil {
		t.Fatal(err)
	}
	if len(beta.Requests) != 1 || beta.Requests[0].ID != "b1" || beta.ProjectID != "beta" {
		t.Fatalf("beta trace = %+v", beta.Requests)
	}
	if _, err := BuildTrace(t.Context(), db, "trace-missing", project); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing trace: %v", err)
	}
	if _, err := BuildTrace(t.Context(), db, "", project); !errors.Is(err, ErrNotFound) {
		t.Fatalf("empty trace: %v", err)
	}
}

func TestRecordIsBestEffort(t *testing.T) {
	db := pgtest.Open(t)
	recorder := NewRecorder(db, slog.New(slog.DiscardHandler))
	insertRequest(t, db, requestFixture{id: "dup", project: "default", trace: "t", kind: "chat", status: "ok", started: time.Now()})
	recorder.Record(t.Context(), "dup", KindLLMTurn, &TurnPayload{Upstream: "up", Model: "m"})
	// A second write for the same request keeps the first observation.
	recorder.Record(t.Context(), "dup", KindLLMTurn, &TurnPayload{Upstream: "other", Model: "m"})
	var kind, upstream string
	if err := db.Raw(`SELECT kind, payload->>'upstream' FROM capgate.request_observations WHERE request_id = 'dup'`).Row().Scan(&kind, &upstream); err != nil {
		t.Fatal(err)
	}
	if kind != KindLLMTurn || upstream != "up" {
		t.Fatalf("observation = %s %s", kind, upstream)
	}
	// A closed pool makes the write fail without blocking or panicking.
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	recorder.Record(context.Background(), "dup", KindLLMTurn, &TurnPayload{})
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("failed observation write blocked for %s", elapsed)
	}
	// A discarded recorder and unseen request IDs never reach the database.
	var nilRecorder *Recorder
	nilRecorder.Record(t.Context(), "dup", KindLLMTurn, &TurnPayload{})
	NewRecorder(nil, nil).Record(t.Context(), "dup", KindLLMTurn, &TurnPayload{})
}

func TestDecodeMCPToolObservation(t *testing.T) {
	payload := &MCPToolPayload{Upstream: "alpha", Tool: "lookup", Status: "ok", DurationMs: 17}
	payload.SetToolCallID("tc-1")
	decoded, err := decodeObservation(traceObservationRow{
		RequestID: "r1",
		Kind:      KindMCPTool,
		Payload:   []byte(`{"tool_call_id":"tc-1","upstream":"alpha","tool":"lookup","status":"ok","duration_ms":17}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Kind != KindMCPTool || decoded.MCPTool == nil || *decoded.MCPTool != *payload {
		t.Fatalf("decoded = %+v, want %+v", decoded, payload)
	}
}

func TestCitationExtractorSingleDeltaDenseRefsAndTailCarry(t *testing.T) {
	t.Parallel()
	var b strings.Builder
	for range 20000 {
		b.WriteString("see kb://docs/dup.md#chunk-1 ")
	}
	b.WriteString("and kb://docs/final.md)kb")
	got := citationTexts(extractCitations(b.String(), "://docs/split.md#chunk-2."))
	want := []string{
		"kb://docs/dup.md#chunk-1",
		"kb://docs/final.md",
		"kb://docs/split.md#chunk-2",
	}
	if len(got) != len(want) {
		t.Fatalf("citations = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("citation[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}
