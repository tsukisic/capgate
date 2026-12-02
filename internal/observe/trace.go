package observe

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"gorm.io/gorm"
)

var (
	// ErrNotFound reports a trace without any gateway request.
	ErrNotFound = errors.New("trace not found")
	// ErrAmbiguousProject reports a trace id that spans several projects. The
	// caller must name the project to keep project isolation strict.
	ErrAmbiguousProject = errors.New("trace spans multiple projects; pass project_id")
)

// CoverageScopeDelivered states what the aggregate covers: only calls the
// gateway itself delivered, never client-side or external agent behavior.
const CoverageScopeDelivered = "gateway_delivered"

// Citation classification for one extracted reference handle.
const (
	StatusExactChunk   = "exact_chunk"
	StatusDocumentOnly = "document_only"
	StatusUndelivered  = "undelivered"
)

// Request kinds read from gw.requests.
const (
	kindChat      = "chat"
	kindEmbedding = "embedding"
	kindRerank    = "rerank"
	kindIngest    = "ingest"
	kindTool      = "tool"
)

// AttemptSummary is one upstream attempt of a trace request.
type AttemptSummary struct {
	Seq           int       `json:"seq"`
	UpstreamID    string    `json:"upstream_id"`
	UpstreamModel *string   `json:"upstream_model"`
	ProtocolOut   *string   `json:"protocol_out"`
	Outcome       string    `json:"outcome"`
	HTTPStatus    *int      `json:"http_status"`
	Error         *string   `json:"error"`
	FirstByteMs   *int64    `json:"first_byte_ms"`
	DurationMs    *int64    `json:"duration_ms"`
	StartedAt     time.Time `json:"started_at"`
}

// CitationTrace is one extracted reference with its traceability status.
type CitationTrace struct {
	URI    string  `json:"uri"`
	Chunk  *uint32 `json:"chunk,omitempty"`
	Status string  `json:"status"`
}

// TraceObservation is the side-channel summary attached to one request.
type TraceObservation struct {
	Kind   string         `json:"kind"`
	Search *SearchPayload `json:"search,omitempty"`
	Tool   *ToolPayload   `json:"tool,omitempty"`
	Turn   *TurnPayload   `json:"turn,omitempty"`
	// Citations classifies each llm_turn reference against what earlier tool
	// calls of the same trace delivered.
	Citations []CitationTrace `json:"citations,omitempty"`
}

// TraceRequest is one gateway request in delivery order.
type TraceRequest struct {
	ID              string            `json:"id"`
	ParentRequestID *string           `json:"parent_request_id"`
	ToolCallID      *string           `json:"tool_call_id,omitempty"`
	Kind            string            `json:"kind"`
	Capability      string            `json:"capability"`
	Status          string            `json:"status"`
	ProtocolIn      *string           `json:"protocol_in"`
	StartedAt       time.Time         `json:"started_at"`
	FinishedAt      *time.Time        `json:"finished_at"`
	InputTokens     *int64            `json:"input_tokens"`
	OutputTokens    *int64            `json:"output_tokens"`
	CachedTokens    *int64            `json:"cached_tokens"`
	ReasoningTokens *int64            `json:"reasoning_tokens"`
	Cost            *int64            `json:"cost"`
	Attempts        []AttemptSummary  `json:"attempts"`
	Observation     *TraceObservation `json:"observation"`
}

// TraceCost sums micro-unit cost by role.
type TraceCost struct {
	TotalCost            int64 `json:"total_cost"`
	LLMCost              int64 `json:"llm_cost"`
	RetrievalSubcallCost int64 `json:"retrieval_subcall_cost"`
	IngestSubcallCost    int64 `json:"ingest_subcall_cost"`
}

// CacheStat aggregates provider-reported cache usage for one delivered
// (upstream, model) pair.
type CacheStat struct {
	Upstream      string  `json:"upstream"`
	Model         string  `json:"model"`
	Turns         int     `json:"turns"`
	ReportedTurns int     `json:"reported_turns"`
	MissingTurns  int     `json:"missing_turns"`
	InputTokens   int64   `json:"input_tokens"`
	CachedTokens  int64   `json:"cached_tokens"`
	HitRate       float64 `json:"hit_rate"`
	MissingRate   float64 `json:"missing_rate"`
}

// TraceRetrieval summarizes the retrieval funnel of one trace.
type TraceRetrieval struct {
	SearchCalls       int `json:"search_calls"`
	DuplicateSearches int `json:"duplicate_searches"`
	RerankedCalls     int `json:"reranked_calls"`
	DegradedCalls     int `json:"degraded_calls"`
	// DeliveredHandles counts delivered chunk ranges across kb_search and kb_tool.
	DeliveredHandles int `json:"delivered_handles"`
}

// TraceCitations summarizes reference traceability over delivered answers.
type TraceCitations struct {
	Total           int     `json:"total"`
	ExactChunk      int     `json:"exact_chunk"`
	DocumentOnly    int     `json:"document_only"`
	Undelivered     int     `json:"undelivered"`
	TraceableRate   float64 `json:"traceable_rate"`
	ExactChunkRate  float64 `json:"exact_chunk_rate"`
	UndeliveredRate float64 `json:"undelivered_rate"`
}

// TraceDetail is the JSON aggregate of GET /admin/traces/{trace_id}.
type TraceDetail struct {
	TraceID       string         `json:"trace_id"`
	ProjectID     string         `json:"project_id"`
	CoverageScope string         `json:"coverage_scope"`
	Requests      []TraceRequest `json:"requests"`
	Cost          TraceCost      `json:"cost"`
	Cache         []CacheStat    `json:"cache"`
	Retrieval     TraceRetrieval `json:"retrieval"`
	Citations     TraceCitations `json:"citations"`
}

type traceRequestRow struct {
	ID              string
	ParentRequestID *string
	ProjectID       string
	ToolCallID      *string
	Kind            string
	Capability      string
	Status          string
	ProtocolIn      *string
	StartedAt       time.Time
	FinishedAt      *time.Time
	InputTokens     *int64
	OutputTokens    *int64
	CachedTokens    *int64
	ReasoningTokens *int64
	Cost            *int64
}

func (traceRequestRow) TableName() string { return "gw.requests" }

type traceAttemptRow struct {
	RequestID     string
	Seq           int
	UpstreamID    string
	UpstreamModel *string
	ProtocolOut   *string
	Outcome       string
	HTTPStatus    *int
	Error         *string
	FirstByteMs   *int64
	DurationMs    *int64
	StartedAt     time.Time
}

func (traceAttemptRow) TableName() string { return "gw.attempts" }

type traceObservationRow struct {
	RequestID string
	Kind      string
	Payload   []byte
}

func (traceObservationRow) TableName() string { return "gw.request_observations" }

// BuildTrace aggregates one trace in delivery order. projectID is optional only
// while the trace stays inside one project; a trace spanning several projects
// needs it.
func BuildTrace(ctx context.Context, db *gorm.DB, traceID, projectID string) (*TraceDetail, error) {
	if db == nil || traceID == "" {
		return nil, ErrNotFound
	}
	query := db.WithContext(ctx).Model(&traceRequestRow{}).Where("trace_id = ?", traceID)
	if projectID != "" {
		query = query.Where("project_id = ?", projectID)
	}
	rows := []traceRequestRow{}
	if err := query.Order("started_at ASC, id ASC").Find(&rows).Error; err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, ErrNotFound
	}
	if projectID == "" {
		for _, row := range rows[1:] {
			if row.ProjectID != rows[0].ProjectID {
				return nil, ErrAmbiguousProject
			}
		}
		projectID = rows[0].ProjectID
	}

	ids := make([]string, len(rows))
	for i, row := range rows {
		ids[i] = row.ID
	}
	attempts := []traceAttemptRow{}
	if err := db.WithContext(ctx).Model(&traceAttemptRow{}).
		Where("request_id IN ?", ids).Order("request_id, seq").Find(&attempts).Error; err != nil {
		return nil, err
	}
	observations := []traceObservationRow{}
	if err := db.WithContext(ctx).Model(&traceObservationRow{}).
		Where("request_id IN ?", ids).Order("request_id").Find(&observations).Error; err != nil {
		return nil, err
	}

	attemptsByRequest := make(map[string][]AttemptSummary, len(attempts))
	for _, attempt := range attempts {
		attemptsByRequest[attempt.RequestID] = append(attemptsByRequest[attempt.RequestID], AttemptSummary{
			Seq: attempt.Seq, UpstreamID: attempt.UpstreamID, UpstreamModel: attempt.UpstreamModel,
			ProtocolOut: attempt.ProtocolOut, Outcome: attempt.Outcome, HTTPStatus: attempt.HTTPStatus,
			Error: attempt.Error, FirstByteMs: attempt.FirstByteMs, DurationMs: attempt.DurationMs,
			StartedAt: attempt.StartedAt.UTC(),
		})
	}
	observationByRequest := make(map[string]traceObservationRow, len(observations))
	for _, observation := range observations {
		observationByRequest[observation.RequestID] = observation
	}

	detail := &TraceDetail{
		TraceID: traceID, ProjectID: projectID, CoverageScope: CoverageScopeDelivered,
		Requests: make([]TraceRequest, 0, len(rows)),
		Cache:    []CacheStat{},
	}
	delivered := newDeliveredSet()
	searchKeys := make(map[string]struct{})
	cacheByModel := make(map[[2]string]*CacheStat)
	cacheOrder := make([][2]string, 0, len(rows))

	rowsByID := make(map[string]traceRequestRow, len(rows))
	for _, row := range rows {
		rowsByID[row.ID] = row
	}

	for _, row := range rows {
		request := TraceRequest{
			ID: row.ID, ParentRequestID: row.ParentRequestID, ToolCallID: row.ToolCallID,
			Kind: row.Kind, Capability: row.Capability, Status: row.Status,
			ProtocolIn: row.ProtocolIn, StartedAt: row.StartedAt.UTC(), FinishedAt: utc(row.FinishedAt),
			InputTokens: row.InputTokens, OutputTokens: row.OutputTokens, CachedTokens: row.CachedTokens,
			ReasoningTokens: row.ReasoningTokens, Cost: row.Cost, Attempts: attemptsByRequest[row.ID],
		}
		if request.Attempts == nil {
			request.Attempts = []AttemptSummary{}
		}
		detail.Cost.TotalCost += valueOf(row.Cost)
		switch row.Kind {
		case kindChat:
			detail.Cost.LLMCost += valueOf(row.Cost)
		case kindEmbedding, kindRerank:
			switch classifySubcallCost(row, rowsByID) {
			case subcallIngest:
				detail.Cost.IngestSubcallCost += valueOf(row.Cost)
			case subcallRetrieval:
				detail.Cost.RetrievalSubcallCost += valueOf(row.Cost)
			}
		}

		if observation, ok := observationByRequest[row.ID]; ok {
			decoded, err := decodeObservation(observation)
			if err != nil {
				return nil, err
			}
			switch decoded.Kind {
			case KindKBSearch:
				detail.Retrieval.SearchCalls++
				if decoded.Search != nil {
					if decoded.Search.Diagnostics != nil {
						if decoded.Search.Diagnostics.Reranked {
							detail.Retrieval.RerankedCalls++
						}
						if decoded.Search.Diagnostics.DegradeReason != "" {
							detail.Retrieval.DegradedCalls++
						}
					}
					if decoded.Search.QueryHash != "" {
						key := decoded.Search.QueryHash + "\x00" + decoded.Search.Scope
						if _, seen := searchKeys[key]; seen {
							detail.Retrieval.DuplicateSearches++
						}
						searchKeys[key] = struct{}{}
					}
					detail.Retrieval.DeliveredHandles += delivered.add(decoded.Search.Delivered)
				}
			case KindKBTool:
				if decoded.Tool != nil {
					detail.Retrieval.DeliveredHandles += delivered.add(decoded.Tool.Delivered)
				}
			case KindLLMTurn:
				if decoded.Turn != nil {
					decoded.Citations = delivered.classify(decoded.Turn.Citations)
					for _, citation := range decoded.Citations {
						detail.Citations.Total++
						switch citation.Status {
						case StatusExactChunk:
							detail.Citations.ExactChunk++
						case StatusDocumentOnly:
							detail.Citations.DocumentOnly++
						default:
							detail.Citations.Undelivered++
						}
					}
					detail.addCacheStat(cacheByModel, &cacheOrder, row, decoded.Turn)
				}
			}
			request.Observation = decoded
		}
		detail.Requests = append(detail.Requests, request)
	}

	for _, key := range cacheOrder {
		stat := cacheByModel[key]
		if stat.InputTokens > 0 {
			stat.HitRate = ratio(stat.CachedTokens, stat.InputTokens)
		}
		if stat.Turns > 0 {
			stat.MissingRate = ratio(int64(stat.MissingTurns), int64(stat.Turns))
		}
		detail.Cache = append(detail.Cache, *stat)
	}
	if detail.Citations.Total > 0 {
		total := int64(detail.Citations.Total)
		detail.Citations.TraceableRate = ratio(total-int64(detail.Citations.Undelivered), total)
		detail.Citations.ExactChunkRate = ratio(int64(detail.Citations.ExactChunk), total)
		detail.Citations.UndeliveredRate = ratio(int64(detail.Citations.Undelivered), total)
	}
	return detail, nil
}

func (detail *TraceDetail) addCacheStat(byModel map[[2]string]*CacheStat, order *[][2]string, row traceRequestRow, turn *TurnPayload) {
	key := [2]string{turn.Upstream, turn.Model}
	stat, ok := byModel[key]
	if !ok {
		stat = &CacheStat{Upstream: turn.Upstream, Model: turn.Model}
		byModel[key] = stat
		*order = append(*order, key)
	}
	stat.Turns++
	if row.CachedTokens == nil {
		stat.MissingTurns++
		return
	}
	stat.ReportedTurns++
	stat.CachedTokens += *row.CachedTokens
	stat.InputTokens += valueOf(row.InputTokens)
}

func decodeObservation(row traceObservationRow) (*TraceObservation, error) {
	decoded := &TraceObservation{Kind: row.Kind}
	switch row.Kind {
	case KindKBSearch:
		decoded.Search = &SearchPayload{}
		if err := json.Unmarshal(row.Payload, decoded.Search); err != nil {
			return nil, err
		}
	case KindKBTool:
		decoded.Tool = &ToolPayload{}
		if err := json.Unmarshal(row.Payload, decoded.Tool); err != nil {
			return nil, err
		}
	case KindLLMTurn:
		decoded.Turn = &TurnPayload{}
		if err := json.Unmarshal(row.Payload, decoded.Turn); err != nil {
			return nil, err
		}
	}
	return decoded, nil
}

// deliveredSet accumulates the chunk ranges handed to the model before a turn.
type deliveredSet struct {
	ranges map[string][]chunkRange
}

type chunkRange struct {
	start uint32
	end   uint32
}

func newDeliveredSet() *deliveredSet {
	return &deliveredSet{ranges: make(map[string][]chunkRange)}
}

func (set *deliveredSet) add(ranges []DeliveredRange) int {
	for _, delivered := range ranges {
		end := max(delivered.ChunkStart, delivered.ChunkEnd)
		set.ranges[delivered.URI] = append(set.ranges[delivered.URI], chunkRange{start: delivered.ChunkStart, end: end})
	}
	return len(ranges)
}

// classify matches each reference against the delivered ranges and keeps the
// delivery order of the answer.
func (set *deliveredSet) classify(citations []Citation) []CitationTrace {
	result := make([]CitationTrace, 0, len(citations))
	for _, citation := range citations {
		status := StatusUndelivered
		ranges := set.ranges[citation.URI]
		if citation.Chunk != nil {
			for _, delivered := range ranges {
				if *citation.Chunk >= delivered.start && *citation.Chunk <= delivered.end {
					status = StatusExactChunk
					break
				}
			}
		}
		if status == StatusUndelivered && len(ranges) > 0 {
			status = StatusDocumentOnly
		}
		result = append(result, CitationTrace{URI: citation.URI, Chunk: citation.Chunk, Status: status})
	}
	return result
}

type subcallRole int

const (
	subcallStandalone subcallRole = iota
	subcallRetrieval
	subcallIngest
)

// classifySubcallCost attributes an embedding/rerank call to ingest or
// retrieval only when its parent request is present in the trace. Standalone
// direct /v1/embeddings or /v1/rerank calls stay in TotalCost without
// inflating retrieval_subcall_cost.
func classifySubcallCost(row traceRequestRow, byID map[string]traceRequestRow) subcallRole {
	if row.ParentRequestID == nil {
		return subcallStandalone
	}
	parent, ok := byID[*row.ParentRequestID]
	if !ok {
		return subcallStandalone
	}
	if parent.Kind == kindIngest || parent.Capability == "save_knowledge" || parent.Capability == "kb-ingest" {
		return subcallIngest
	}
	if parent.Kind == kindTool {
		return subcallRetrieval
	}
	return subcallStandalone
}

func utc(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	converted := value.UTC()
	return &converted
}

func valueOf(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func ratio(part, whole int64) float64 {
	if whole <= 0 {
		return 0
	}
	return math.Round(float64(part)/float64(whole)*10000) / 10000
}
