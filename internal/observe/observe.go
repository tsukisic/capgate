// Package observe stores the v1.3 side-channel per-request observation summary
// and aggregates one trace across the model gateway and MCP tool calls.
//
// Observation payloads hold metadata only: no prompt text, no answer body and
// no complete tool arguments. Answers are reduced to structured kb:// reference
// handles, and tool calls to delivered chunk ranges plus the retrieval funnel.
package observe

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"strings"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"gorm.io/gorm"
)

// Observation kinds stored in capgate.request_observations.kind.
const (
	KindLLMTurn  = "llm_turn"
	KindKBSearch = "kb_search"
	KindKBTool   = "kb_tool"
	KindMCPTool  = "mcp_tool"
)

// DeliveredRange is one chunk range a tool call handed to the model, keyed by
// the canonical kb:// URI without a fragment.
type DeliveredRange struct {
	URI        string  `json:"uri"`
	VersionSeq *uint32 `json:"version_seq,omitempty"`
	ChunkStart uint32  `json:"chunk_start"`
	ChunkEnd   uint32  `json:"chunk_end"`
	Truncated  bool    `json:"truncated,omitempty"`
}

// SearchFunnel mirrors the compact search diagnostics of one search call.
type SearchFunnel struct {
	BM25Hits      uint32 `json:"bm25_hits"`
	VecHits       uint32 `json:"vec_hits"`
	FusedHits     uint32 `json:"fused_hits"`
	Reranked      bool   `json:"reranked"`
	DegradeReason string `json:"degrade_reason"`
}

// Citation is a structured reference handle extracted from delivered answer text.
type Citation = call.Citation

// SearchPayload is the stored payload of a search_knowledge call.
type SearchPayload struct {
	ToolCallID  string           `json:"tool_call_id,omitempty"`
	QueryHash   string           `json:"query_hash"`
	Scope       string           `json:"scope,omitempty"`
	TopK        uint32           `json:"top_k,omitempty"`
	Diagnostics *SearchFunnel    `json:"diagnostics,omitempty"`
	Delivered   []DeliveredRange `json:"delivered"`
}

// ToolPayload is the stored payload of a read_document or grep_knowledge call.
type ToolPayload struct {
	ToolCallID string           `json:"tool_call_id,omitempty"`
	Delivered  []DeliveredRange `json:"delivered"`
}

// MCPToolPayload is the stored metadata-only summary of one remote MCP tool call.
type MCPToolPayload struct {
	ToolCallID string `json:"tool_call_id,omitempty"`
	Upstream   string `json:"upstream"`
	Tool       string `json:"tool"`
	Status     string `json:"status"`
	DurationMs int64  `json:"duration_ms"`
}

// TurnPayload is the stored payload of one delivered model turn.
type TurnPayload struct {
	Upstream    string     `json:"upstream"`
	Model       string     `json:"model"`
	AffinityHit bool       `json:"affinity_hit,omitempty"`
	InToolLoop  bool       `json:"in_tool_loop,omitempty"`
	Citations   []Citation `json:"citations"`
}

// ToolCallIdentified lets the MCP middleware attach the per-call tool call ID
// after the handler has built the payload.
type ToolCallIdentified interface {
	SetToolCallID(string)
}

// SetToolCallID implements ToolCallIdentified.
func (p *SearchPayload) SetToolCallID(id string) { p.ToolCallID = id }

// SetToolCallID implements ToolCallIdentified.
func (p *ToolPayload) SetToolCallID(id string) { p.ToolCallID = id }

// SetToolCallID implements ToolCallIdentified.
func (p *MCPToolPayload) SetToolCallID(id string) { p.ToolCallID = id }

// writeTimeout bounds one observation write. It matches ledger.WriteTimeout
// without importing the ledger package, which would make the ledger test binary
// depend on the proxy through this package.
const writeTimeout = 5 * time.Second

const insertObservationSQL = `INSERT INTO capgate.request_observations (request_id, kind, payload)
VALUES (?, ?, ?::jsonb) ON CONFLICT (request_id) DO NOTHING`

// Recorder writes one observation per request, best effort. A nil Recorder
// discards every record, which keeps observation optional in tests and in
// deployments without a database.
type Recorder struct {
	db  *gorm.DB
	log *slog.Logger
}

// NewRecorder returns nil when db is nil so callers can chain it unconditionally.
func NewRecorder(db *gorm.DB, log *slog.Logger) *Recorder {
	if db == nil {
		return nil
	}
	if log == nil {
		log = slog.Default()
	}
	return &Recorder{db: db, log: log}
}

// Record writes the payload after the request finished. The write runs on a
// detached context so a canceled client request still records, and any failure
// only logs: observation never changes a request result.
func (r *Recorder) Record(ctx context.Context, requestID, kind string, payload any) {
	if r == nil || r.db == nil || requestID == "" || kind == "" {
		return
	}
	data, err := json.Marshal(payload)
	if err != nil {
		r.log.Warn("observation payload not encoded", "request_id", requestID, "kind", kind, "error", err)
		return
	}
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), writeTimeout)
	defer cancel()
	if err := r.db.WithContext(writeCtx).Exec(insertObservationSQL, requestID, kind, string(data)).Error; err != nil {
		r.log.Warn("observation write failed", "request_id", requestID, "kind", kind, "error", err)
	}
}

// QueryHash is the truncated SHA-256 hex digest of a normalized query. It lets
// the trace aggregate count repeated searches without storing the query.
func QueryHash(query string) string {
	normalized := strings.ToLower(strings.Join(strings.Fields(query), " "))
	digest := sha256.Sum256([]byte(normalized))
	return hex.EncodeToString(digest[:8])
}
