package server

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/capgate/internal/delegation"
	"github.com/tsukisic/capgate/internal/entitlement"
	pb "github.com/tsukisic/capgate/internal/gen/knowledge/v1"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/observe"
	"github.com/tsukisic/capgate/internal/requestid"
	"github.com/tsukisic/capgate/internal/tools/kb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	searchKnowledge    = "search_knowledge"
	grepKnowledge      = "grep_knowledge"
	readDocument       = "read_document"
	listKnowledge      = "list_knowledge"
	saveKnowledge      = "save_knowledge"
	getJobStatus       = "get_job_status"
	kbUsageGuidePrompt = "kb_usage_guide"
)

var kbReadTools = []string{searchKnowledge, grepKnowledge, readDocument, listKnowledge}

// canUseKBGuidePrompt is the single shared entitlement predicate for both
// registering kb_usage_guide and authorizing direct prompts/get calls.
func canUseKBGuidePrompt(access *entitlement.Snapshot) bool {
	if access == nil {
		return true
	}
	for _, name := range kbReadTools {
		if access.AllowsTool(name, entitlement.Read) {
			return true
		}
	}
	return false
}

func hasKBGrant(access *entitlement.Snapshot, mode string) bool {
	if access == nil {
		return true
	}
	for _, grant := range access.Grants {
		if grant.Mode == mode {
			return true
		}
	}
	return false
}

func (tools knowledgeTools) allowsPrompt(name string) bool {
	if name == kbUsageGuidePrompt {
		return canUseKBGuidePrompt(tools.access)
	}
	return false
}

func kbUsageGuideText(tools knowledgeTools) string {
	var b strings.Builder
	b.WriteString("Knowledge Base Usage Guide (kb:// virtual paths)\n\nTools:\n")
	if tools.allows(listKnowledge) {
		b.WriteString("- list_knowledge: list immediate directories and documents (L0) to discover paths and pick a scope or tags.\n")
	}
	if tools.allows(searchKnowledge) {
		b.WriteString("- search_knowledge: hybrid semantic and keyword retrieval for natural-language queries.\n")
	}
	if tools.allows(grepKnowledge) {
		b.WriteString("- grep_knowledge: exact literal or regex line match (up to 50 lines) for error codes, commands, identifiers, or config keys.\n")
	}
	if tools.allows(readDocument) {
		b.WriteString("- read_document: set outline=true (L1) to inspect a long document's section-to-chunk map first, then read specific chunks (L2) and pass the response's next_chunk as from_chunk together with the original version_seq to continue in the same version.\n")
	}
	if tools.allows(getJobStatus) {
		b.WriteString("- get_job_status: poll an ingestion job by job_id for pending, running, done, or failed status and resulting version_seq.\n")
	}
	b.WriteString("Always cite retrieved passages with verbatim kb://<path>#chunk-N references.\n\n")
	b.WriteString("Search Anomaly Fallback Checklist:\n")

	if tools.allows(grepKnowledge) {
		b.WriteString("- bm25=0: narrow the query to concrete keywords or switch to grep_knowledge for exact strings.\n")
	} else {
		b.WriteString("- bm25=0: narrow the query to concrete keywords or exact terms.\n")
	}

	b.WriteString("- results=0: widen or clear scope/tags")
	if tools.allows(listKnowledge) {
		b.WriteString(", call list_knowledge to confirm paths")
	}
	if tools.allows(grepKnowledge) {
		b.WriteString(", or retry with grep_knowledge")
	}
	b.WriteString(".\n")

	if tools.allows(readDocument) {
		b.WriteString("- reranked=false: ranking fell back to RRF order (check degrade); verify multiple top hits and expand key passages with read_document.\n")
		b.WriteString("- truncated=true: call read_document with the hit's kb://<path>#chunk-N URI (passing next_chunk as from_chunk together with version_seq when continuing) to read the complete chunk.")
	} else {
		b.WriteString("- reranked=false: ranking fell back to RRF order (check degrade); verify multiple top hits carefully.\n")
		b.WriteString("- truncated=true: note the hit's kb://<path>#chunk-N URI was truncated and narrow the query if key context is cut off.")
	}

	if hasKBGrant(tools.access, entitlement.Write) {
		pollHint := "GET /api/kb/jobs/:id"
		if tools.allows(getJobStatus) {
			pollHint = "get_job_status or GET /api/kb/jobs/:id"
		}
		if tools.allows(saveKnowledge) {
			b.WriteString("\n\nTo write or update documents, use save_knowledge for Markdown notes or POST /api/kb/documents (multipart/form-data with path, file, optional tags; PDF/HTML/MD/TXT up to 30 MiB; same Bearer API key), then poll job_id with ")
		} else {
			b.WriteString("\n\nTo upload documents, send multipart/form-data (fields: path, file, optional tags; PDF/HTML/MD/TXT up to 30 MiB) to POST /api/kb/documents using the same Bearer API key, then poll job_id with ")
		}
		b.WriteString(pollHint)
		b.WriteByte('.')
	}
	return b.String()
}

func (tools knowledgeTools) allows(name string) bool {
	if tools.access == nil {
		return true
	}
	switch name {
	case searchKnowledge, grepKnowledge, readDocument, listKnowledge:
		return tools.access.AllowsTool(name, entitlement.Read)
	case saveKnowledge:
		return tools.access.AllowsTool(name, entitlement.Write)
	case getJobStatus:
		// The knowledge service answers a job for either a write grant on the
		// uploaded path or a read grant on the active document.
		return tools.access.AllowsTool(name, entitlement.Read) || tools.access.AllowsTool(name, entitlement.Write)
	default:
		return false
	}
}

func (tools knowledgeTools) register(server *mcp.Server) {
	// MCP clients treat omitted destructiveHint and openWorldHint as true by default,
	// so read-only tools explicitly advertise non-destructive, idempotent, closed-world access.
	falseHint := false
	readOnly := &mcp.ToolAnnotations{
		ReadOnlyHint:    true,
		DestructiveHint: &falseHint,
		IdempotentHint:  true,
		OpenWorldHint:   &falseHint,
	}
	closedWrite := &mcp.ToolAnnotations{
		OpenWorldHint: &falseHint,
	}
	addKnowledgeTool(tools, server, &mcp.Tool{
		Name: searchKnowledge, Description: "Search the knowledge base for relevant passages. Use grep_knowledge for exact text and read_document to expand a citation.",
		Annotations: readOnly,
	}, tools.search)
	addKnowledgeTool(tools, server, &mcp.Tool{
		Name: grepKnowledge, Description: "Find exact error codes, commands, or other text in the knowledge base. Returns up to 50 matching lines.",
		Annotations: readOnly,
	}, tools.grep)
	addKnowledgeTool(tools, server, &mcp.Tool{
		Name: readDocument, Description: "Read consecutive whole chunks from a kb:// citation, or set outline=true to inspect the document's section-to-chunk map (L1) first. Pass next_chunk as from_chunk together with version_seq to continue in the same version.",
		Annotations: readOnly,
	}, tools.read)
	addKnowledgeTool(tools, server, &mcp.Tool{
		Name: listKnowledge, Description: "List the immediate subdirectories and documents of a directory. Use these paths to choose a search scope or read a document.",
		Annotations: readOnly,
	}, tools.list)
	addKnowledgeTool(tools, server, &mcp.Tool{
		Name: saveKnowledge, Description: "Submit a Markdown note for indexing. Saving to the same path creates a new version.",
		Annotations: closedWrite,
	}, tools.save)
	addKnowledgeTool(tools, server, &mcp.Tool{
		Name: getJobStatus, Description: "Check an indexing job started by save_knowledge or HTTP POST /api/kb/documents. Returns pending, running, done or failed, with the resulting version and any error.",
		Annotations: readOnly,
	}, tools.job)
	tools.registerPrompts(server)
}

func (tools knowledgeTools) registerPrompts(server *mcp.Server) {
	if !canUseKBGuidePrompt(tools.access) {
		return
	}
	server.AddPrompt(&mcp.Prompt{
		Name:        kbUsageGuidePrompt,
		Description: "General-purpose knowledge base retrieval, progressive disclosure, and anomaly fallback guide.",
	}, tools.kbUsageGuide)
}

func (tools knowledgeTools) kbUsageGuide(_ context.Context, _ *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	return &mcp.GetPromptResult{
		Description: "General-purpose knowledge base usage guide.",
		Messages: []*mcp.PromptMessage{{
			Role:    "user",
			Content: &mcp.TextContent{Text: kbUsageGuideText(tools)},
		}},
	}, nil
}

type searchKnowledgeInput struct {
	Query string   `json:"query" jsonschema:"Natural language query."`
	Scope *string  `json:"scope,omitempty" jsonschema:"Document path or directory prefix ending in a slash."`
	Tags  []string `json:"tags,omitempty" jsonschema:"Match any of these tags."`
	TopK  *uint32  `json:"top_k,omitempty" jsonschema:"Number of hits, 1–20. Defaults to 8."`
}

type knowledgeSearchResult struct {
	Chunk      kbChunk `json:"chunk"`
	Score      float64 `json:"score"`
	HitChunk   uint32  `json:"hit_chunk"`
	ChunkStart uint32  `json:"chunk_start"`
	ChunkEnd   uint32  `json:"chunk_end"`
	Truncated  bool    `json:"truncated"`
	VersionSeq *uint32 `json:"version_seq"`
}

type knowledgeSearchDiagnostics struct {
	BM25Hits      uint32 `json:"bm25_hits"`
	VecHits       uint32 `json:"vec_hits"`
	FusedHits     uint32 `json:"fused_hits"`
	Reranked      bool   `json:"reranked"`
	DegradeReason string `json:"degrade_reason"`
}

// searchDiagnostics reports the compact retrieval funnel for observation and
// anomaly text diagnostics. The legacy top-level reranked field and
// diagnostics.reranked always carry the same value.
func searchDiagnostics(response *pb.SearchResponse) knowledgeSearchDiagnostics {
	diagnostics := response.GetDiagnostics()
	return knowledgeSearchDiagnostics{
		BM25Hits: diagnostics.GetBm25Hits(), VecHits: diagnostics.GetVecHits(),
		FusedHits:     diagnostics.GetFusedHits(),
		Reranked:      response.GetReranked() || diagnostics.GetReranked(),
		DegradeReason: diagnostics.GetDegradeReason(),
	}
}

func isSearchDiagnosticsAnomaly(resultCount int, diagnostics knowledgeSearchDiagnostics) bool {
	return resultCount == 0 || diagnostics.BM25Hits == 0 || diagnostics.VecHits == 0 || !diagnostics.Reranked
}

var singleLineReplacer = strings.NewReplacer("\r\n", " ", "\r", " ", "\n", " ")

func formatSearchDiagnosticsLine(diagnostics knowledgeSearchDiagnostics) string {
	degrade := strings.TrimSpace(singleLineReplacer.Replace(diagnostics.DegradeReason))
	if degrade == "" {
		degrade = "none"
	}
	return fmt.Sprintf("[search_diagnostics: bm25=%d vec=%d fused=%d reranked=%t degrade=%s]",
		diagnostics.BM25Hits, diagnostics.VecHits, diagnostics.FusedHits, diagnostics.Reranked, degrade)
}

func (tools knowledgeTools) delegateContext(ctx context.Context, caps []string, ingest bool) (context.Context, error) {
	delegated, err := signDelegationContext(ctx, tools.client, tools.signer, tools.access, traceIDFromContext(ctx), caps, ingest)
	if err != nil {
		if errors.Is(err, errDelegationSignerUnconfigured) {
			return nil, status.Error(codes.Internal, err.Error())
		}
		return nil, status.Error(codes.Internal, "failed to sign delegation token")
	}
	return delegated, nil
}

func (tools knowledgeTools) search(ctx context.Context, in searchKnowledgeInput) (string, any, error) {
	ctx, err := tools.delegateContext(ctx, delegation.CapsForSearch(), false)
	if err != nil {
		return "", nil, err
	}
	response, err := tools.client.Search(ctx, &pb.SearchRequest{
		Query: in.Query, Scope: in.Scope, Tags: in.Tags, TopK: in.TopK,
		ParentRequestId: requestid.FromContext(ctx),
	})
	if err != nil {
		return "", nil, err
	}
	results := make([]knowledgeSearchResult, 0, len(response.Results))
	delivered := make([]observe.DeliveredRange, 0, len(response.Results))
	// diagnostics.reranked is authoritative; the legacy top-level field mirrors it.
	diagnostics := searchDiagnostics(response)
	tools.metrics.IncKBSearch(diagnostics.Reranked, diagnostics.DegradeReason)
	var text strings.Builder
	for _, result := range response.Results {
		chunk := projectKBChunk(result.Chunk)
		results = append(results, knowledgeSearchResult{
			Chunk: chunk, Score: result.Score, HitChunk: result.HitChunk,
			ChunkStart: result.ChunkStart, ChunkEnd: result.ChunkEnd,
			Truncated: result.Truncated, VersionSeq: knowledgeVersion(result.VersionSeq),
		})
		delivered = append(delivered, observe.DeliveredRange{
			URI: chunk.URI, VersionSeq: knowledgeVersion(result.VersionSeq),
			ChunkStart: result.ChunkStart, ChunkEnd: result.ChunkEnd, Truncated: result.Truncated,
		})
		ref := chunkReference(chunk.URI, result.HitChunk)
		fmt.Fprintf(&text, "%s%s  %.8g\n%s\n", ref, chunkHeading(chunk), result.Score, chunk.Text)
		if result.Truncated {
			fmt.Fprintf(&text, "The hit was truncated. Use read_document with uri=%q to read the whole chunk.\n", ref)
		}
		text.WriteByte('\n')
	}
	if len(results) == 0 {
		text.WriteString("No matching passages. Try a broader query or scope.")
	}
	observeToolCall(ctx, observe.KindKBSearch, &observe.SearchPayload{
		QueryHash: observe.QueryHash(in.Query), Scope: valueOrZero(in.Scope), TopK: valueOrZero(in.TopK),
		Diagnostics: &observe.SearchFunnel{
			BM25Hits: diagnostics.BM25Hits, VecHits: diagnostics.VecHits,
			FusedHits: diagnostics.FusedHits, Reranked: diagnostics.Reranked,
			DegradeReason: diagnostics.DegradeReason,
		},
		Delivered: delivered,
	})
	outputText := strings.TrimRight(text.String(), "\n")
	if isSearchDiagnosticsAnomaly(len(results), diagnostics) {
		if outputText != "" {
			outputText += "\n"
		}
		outputText += formatSearchDiagnosticsLine(diagnostics)
	}
	return outputText, map[string]any{
		"results": results, "reranked": diagnostics.Reranked, "diagnostics": diagnostics,
	}, nil
}

type grepKnowledgeInput struct {
	Pattern string  `json:"pattern" jsonschema:"Literal text to find, or a simple regular expression when regex is true."`
	Scope   *string `json:"scope,omitempty" jsonschema:"Document path or directory prefix ending in a slash."`
	Regex   bool    `json:"regex,omitempty"`
}

type knowledgeGrepMatch struct {
	URI        string  `json:"uri"`
	HitChunk   uint32  `json:"hit_chunk"`
	Line       string  `json:"line"`
	VersionSeq *uint32 `json:"version_seq"`
}

func (tools knowledgeTools) grep(ctx context.Context, in grepKnowledgeInput) (string, any, error) {
	ctx, err := tools.delegateContext(ctx, delegation.CapsNone(), false)
	if err != nil {
		return "", nil, err
	}
	response, err := tools.client.Grep(ctx, &pb.GrepRequest{Pattern: in.Pattern, Scope: in.Scope, Regex: in.Regex})
	if err != nil {
		return "", nil, err
	}
	matches := make([]knowledgeGrepMatch, 0, len(response.Matches))
	delivered := make([]observe.DeliveredRange, 0, len(response.Matches))
	var text strings.Builder
	for _, match := range response.Matches {
		matches = append(matches, knowledgeGrepMatch{
			URI: match.Uri, HitChunk: match.HitChunk, Line: match.Line,
			VersionSeq: knowledgeVersion(match.VersionSeq),
		})
		delivered = append(delivered, observe.DeliveredRange{
			URI: match.Uri, VersionSeq: knowledgeVersion(match.VersionSeq),
			ChunkStart: match.HitChunk, ChunkEnd: match.HitChunk,
		})
		fmt.Fprintf(&text, "%s  %s\n", chunkReference(match.Uri, match.HitChunk), match.Line)
	}
	if len(matches) == 0 {
		text.WriteString("No matching lines. Try a shorter pattern or a broader scope.")
	}
	observeToolCall(ctx, observe.KindKBTool, &observe.ToolPayload{Delivered: delivered})
	return strings.TrimRight(text.String(), "\n"), map[string]any{"matches": matches}, nil
}

type readDocumentInput struct {
	URI        string  `json:"uri" jsonschema:"Document URI kb://path, optionally ending in #chunk-N."`
	FromChunk  *uint32 `json:"from_chunk,omitempty" jsonschema:"Zero-based starting chunk. Overrides the URI fragment."`
	MaxChars   *uint32 `json:"max_chars,omitempty" jsonschema:"Character budget, defaults to 4000. The first chunk is always returned whole."`
	VersionSeq *uint32 `json:"version_seq,omitempty" jsonschema:"Version from the previous response when continuing a read."`
	Outline    bool    `json:"outline,omitempty" jsonschema:"When true, return the document's section-to-chunk outline (L1) instead of chunk text."`
}

type kbOutlineEntry struct {
	HeadingPath string  `json:"heading_path"`
	ChunkStart  uint32  `json:"chunk_start"`
	ChunkEnd    uint32  `json:"chunk_end"`
	PageStart   *uint32 `json:"page_start"`
	PageEnd     *uint32 `json:"page_end"`
}

func (tools knowledgeTools) read(ctx context.Context, in readDocumentInput) (string, any, error) {
	uri, fragment, hasFragment := strings.Cut(in.URI, "#")
	if !strings.HasPrefix(uri, "kb://") || uri == "kb://" {
		return "", nil, status.Error(codes.InvalidArgument, "use a kb:// document URI")
	}
	from := in.FromChunk
	if hasFragment {
		digits, ok := strings.CutPrefix(fragment, "chunk-")
		offset, err := strconv.ParseUint(digits, 10, 32)
		if !ok || err != nil {
			return "", nil, status.Error(codes.InvalidArgument, "use a fragment of the form #chunk-N with a zero-based decimal index")
		}
		if from == nil {
			from = new(uint32(offset))
		}
	}
	ctx, err := tools.delegateContext(ctx, delegation.CapsNone(), false)
	if err != nil {
		return "", nil, err
	}
	if in.Outline {
		response, err := tools.client.Read(ctx, &pb.ReadRequest{
			Uri: uri, FromChunk: from, VersionSeq: in.VersionSeq, Outline: true,
		})
		if err != nil {
			return "", nil, err
		}
		// An older KB service ignores the unknown outline field and returns chunks.
		if len(response.Outline) == 0 && len(response.Chunks) > 0 {
			return "", nil, status.Error(codes.Unimplemented, "knowledge service does not support outline mode; call read_document without outline=true")
		}
		version := knowledgeVersion(response.VersionSeq)
		outline := make([]kbOutlineEntry, 0, len(response.Outline))
		var text strings.Builder
		if version != nil {
			fmt.Fprintf(&text, "Outline of %s (version %d):\n", uri, *version)
		} else {
			fmt.Fprintf(&text, "Outline of %s:\n", uri)
		}
		for _, entry := range response.Outline {
			outline = append(outline, kbOutlineEntry{
				HeadingPath: entry.HeadingPath,
				ChunkStart:  entry.ChunkStart,
				ChunkEnd:    entry.ChunkEnd,
				PageStart:   entry.PageStart,
				PageEnd:     entry.PageEnd,
			})
			span := fmt.Sprintf("chunk %d", entry.ChunkStart)
			if entry.ChunkEnd > entry.ChunkStart {
				span = fmt.Sprintf("chunks %d-%d", entry.ChunkStart, entry.ChunkEnd)
			}
			pages := ""
			if entry.PageStart != nil && entry.PageEnd != nil {
				if *entry.PageStart == *entry.PageEnd {
					pages = fmt.Sprintf(" (p.%d)", *entry.PageStart)
				} else {
					pages = fmt.Sprintf(" (p.%d-%d)", *entry.PageStart, *entry.PageEnd)
				}
			}
			heading := entry.HeadingPath
			if heading == "" {
				heading = "(untitled)"
			}
			fmt.Fprintf(&text, "- %s%s  %s\n", span, pages, heading)
		}
		if len(outline) == 0 {
			text.WriteString("No indexed chunks in this document.")
		} else if response.NextChunk != nil {
			fmt.Fprintf(&text, "Continue outline with read_document using uri=%q, outline=true, from_chunk=%d", uri, *response.NextChunk)
			if version != nil {
				fmt.Fprintf(&text, ", version_seq=%d", *version)
			}
			text.WriteByte('.')
		} else {
			fmt.Fprintf(&text, "Use read_document with uri=%q to read a section.", uri+"#chunk-N")
		}
		// An outline returns headings and chunk ranges only, not passage text, so it
		// does not record delivered evidence ranges for citation traceability.
		return strings.TrimRight(text.String(), "\n"), map[string]any{
			"outline": outline, "next_chunk": response.NextChunk, "version_seq": version,
		}, nil
	}
	request := &pb.ReadRequest{Uri: uri, FromChunk: from, MaxChars: in.MaxChars, VersionSeq: in.VersionSeq}
	response, err := tools.client.Read(ctx, request)
	if err != nil {
		return "", nil, err
	}
	chunks := make([]kbChunk, 0, len(response.Chunks))
	delivered := make([]observe.DeliveredRange, 0, len(response.Chunks))
	var text strings.Builder
	for i, chunk := range response.Chunks {
		projected := projectKBChunk(chunk)
		chunks = append(chunks, projected)
		index := request.GetFromChunk() + uint32(i)
		delivered = append(delivered, observe.DeliveredRange{
			URI: projected.URI, VersionSeq: knowledgeVersion(response.VersionSeq),
			ChunkStart: index, ChunkEnd: index,
		})
		fmt.Fprintf(&text, "%s%s\n%s\n\n", chunkReference(projected.URI, index), chunkHeading(projected), projected.Text)
	}
	if len(chunks) == 0 {
		text.WriteString("No chunks at this offset. Use an earlier chunk index to read the document.")
	}
	observeToolCall(ctx, observe.KindKBTool, &observe.ToolPayload{Delivered: delivered})
	version := knowledgeVersion(response.VersionSeq)
	if response.NextChunk != nil {
		fmt.Fprintf(&text, "Continue with read_document using uri=%q, from_chunk=%d", uri, *response.NextChunk)
		if version != nil {
			fmt.Fprintf(&text, ", version_seq=%d", *version)
		}
		text.WriteByte('.')
	}
	return strings.TrimRight(text.String(), "\n"), map[string]any{
		"chunks": chunks, "next_chunk": response.NextChunk, "version_seq": version,
	}, nil
}

type listKnowledgeInput struct {
	Prefix *string  `json:"prefix,omitempty" jsonschema:"Directory prefix such as runbooks/; omit to list the root."`
	Tags   []string `json:"tags,omitempty" jsonschema:"Match any of these tags."`
}

type knowledgeListDocument struct {
	kbDocument
	ActiveScannedPageCount *uint32 `json:"active_scanned_page_count"`
}

func (tools knowledgeTools) list(ctx context.Context, in listKnowledgeInput) (string, any, error) {
	ctx, err := tools.delegateContext(ctx, delegation.CapsNone(), false)
	if err != nil {
		return "", nil, err
	}
	response, err := tools.client.List(ctx, &pb.ListRequest{Prefix: in.Prefix, Tags: in.Tags})
	if err != nil {
		return "", nil, err
	}
	documents := make([]knowledgeListDocument, 0, len(response.Documents))
	directories := append([]string{}, response.Directories...)
	var text strings.Builder
	for _, directory := range directories {
		fmt.Fprintln(&text, directory)
	}
	for _, doc := range response.Documents {
		documents = append(documents, knowledgeListDocument{
			kbDocument: projectKBDocument(doc), ActiveScannedPageCount: doc.ActiveScannedPageCount,
		})
		details := append([]string{doc.Title}, doc.Tags...)
		details = append(details, fmt.Sprintf("%d chunks", doc.ChunkCount))
		fmt.Fprintf(&text, "%s  (%s)\n", doc.Path, strings.Join(details, ", "))
	}
	if len(directories) == 0 && len(documents) == 0 {
		text.WriteString("No directories or documents. Try another prefix or tag.")
	}
	return strings.TrimRight(text.String(), "\n"), map[string]any{
		"directories": directories, "documents": documents,
	}, nil
}

type saveKnowledgeInput struct {
	Path    string   `json:"path" jsonschema:"Relative document path, for example notes/runbook.md."`
	Content string   `json:"content" jsonschema:"UTF-8 Markdown text, up to 10 MiB."`
	Tags    []string `json:"tags,omitempty"`
}

type getJobStatusInput struct {
	JobID string `json:"job_id" jsonschema:"Job ID returned by save_knowledge or POST /api/kb/documents."`
}

// job reports the state of an indexing job submitted through save_knowledge or
// POST /api/kb/documents. The knowledge service applies the same project and
// grant checks as the upload.
func (tools knowledgeTools) job(ctx context.Context, in getJobStatusInput) (string, any, error) {
	jobID := strings.TrimSpace(in.JobID)
	if jobID == "" || invalidKBText(jobID) {
		return "", nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	ctx, err := tools.delegateContext(ctx, delegation.CapsNone(), false)
	if err != nil {
		return "", nil, err
	}
	response, err := tools.client.GetJob(ctx, &pb.GetJobRequest{JobId: jobID})
	if err != nil {
		return "", nil, err
	}
	state := kbJobState(response.GetState())
	version := knowledgeVersion(response.GetVersionSeq())
	var text strings.Builder
	fmt.Fprintf(&text, "Job %s is %s", response.GetJobId(), state)
	if version != nil {
		fmt.Fprintf(&text, " (version %d)", *version)
	}
	text.WriteByte('.')
	if response.GetError() != "" {
		fmt.Fprintf(&text, " Error: %s", response.GetError())
	}
	if response.ScannedPageCount != nil {
		fmt.Fprintf(&text, " Scanned pages: %d.", *response.ScannedPageCount)
	}
	return text.String(), map[string]any{
		"job_id": response.GetJobId(), "state": state, "error": response.GetError(),
		"version_seq": version, "scanned_page_count": response.ScannedPageCount,
	}, nil
}

func (tools knowledgeTools) save(ctx context.Context, in saveKnowledgeInput) (string, any, error) {
	if len(in.Content) > kb.MaxMarkdownBytes {
		return "", nil, status.Error(codes.ResourceExhausted, "Markdown exceeds the 10 MiB upload limit")
	}
	ctx, err := tools.delegateContext(ctx, delegation.CapsForIngest(), true)
	if err != nil {
		return "", nil, err
	}
	response, err := tools.client.Upload(ctx, &pb.CreateDocumentMetadata{
		Path: in.Path, Tags: in.Tags, ContentType: new("text/markdown; charset=utf-8"),
		ParentRequestId: requestid.FromContext(ctx), ConsumerId: new(identity.FromContext(ctx).ConsumerID),
	}, strings.NewReader(in.Content))
	if err != nil {
		return "", nil, err
	}
	return fmt.Sprintf("Submitted indexing job %s. The note will be searchable once indexing completes.", response.JobId),
		map[string]any{"job_id": response.JobId}, nil
}

func knowledgeVersion(version uint32) *uint32 {
	if version == 0 {
		return nil
	}
	return &version
}

func valueOrZero[T any](value *T) T {
	if value == nil {
		var zero T
		return zero
	}
	return *value
}

func chunkReference(uri string, index uint32) string {
	return fmt.Sprintf("%s#chunk-%d", uri, index)
}

func chunkHeading(chunk kbChunk) string {
	if chunk.HeadingPath == "" {
		return ""
	}
	return "  (" + chunk.HeadingPath + ")"
}
