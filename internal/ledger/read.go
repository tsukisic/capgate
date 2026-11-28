package ledger

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/protocol"
	"gorm.io/gorm"
)

// ErrNotFound indicates that the requested ledger entry does not exist.
var ErrNotFound = errors.New("ledger request not found")

type Request struct {
	ParentRequestID *string            `json:"parent_request_id"`
	ProjectID       string             `json:"project_id"`
	CallerID        string             `json:"caller_id"`
	Kind            string             `json:"kind"`
	ID              string             `json:"id"`
	ConsumerID      string             `json:"consumer_id"`
	Client          *string            `json:"client"`
	TraceID         *string            `json:"trace_id"`
	ToolCallID      *string            `json:"tool_call_id,omitempty"`
	Capability      string             `json:"capability"`
	ProtocolIn      *protocol.Protocol `json:"protocol_in"`
	Stream          bool               `json:"stream"`
	Status          call.RequestStatus `json:"status"`
	RejectReason    *string            `json:"reject_reason"`
	InputTokens     *int64             `json:"input_tokens"`
	CachedTokens    *int64             `json:"cached_tokens"`
	ReasoningTokens *int64             `json:"reasoning_tokens"`
	OutputTokens    *int64             `json:"output_tokens"`
	Cost            *int64             `json:"cost"`
	UsageStatus     *string            `json:"usage_status"`
	FirstOutputMs   *int64             `json:"first_output_ms"`
	DurationMs      *int64             `json:"duration_ms"`
	StartedAt       time.Time          `json:"started_at"`
	FinishedAt      *time.Time         `json:"finished_at"`
}
type Attempt struct {
	Seq           int                 `json:"seq"`
	UpstreamID    string              `json:"upstream_id"`
	UpstreamModel *string             `json:"upstream_model"`
	ProtocolOut   *protocol.Protocol  `json:"protocol_out"`
	Outcome       call.AttemptOutcome `json:"outcome"`
	HTTPStatus    *int                `json:"http_status"`
	Error         *string             `json:"error"`
	FirstByteMs   *int64              `json:"first_byte_ms"`
	DurationMs    *int64              `json:"duration_ms"`
	StartedAt     time.Time           `json:"started_at"`
}
type Filter struct {
	ConsumerID, TraceID, Client string
	Since                       *time.Time
	Before                      *time.Time
	BeforeID                    string
	Limit                       int
}

func (l *Ledger) Requests(ctx context.Context, f Filter) ([]Request, error) {
	q := l.db.WithContext(ctx).Model(&requestRow{})
	if f.ConsumerID != "" {
		q = q.Where("consumer_id = ?", f.ConsumerID)
	}
	if f.TraceID != "" {
		q = q.Where("trace_id = ?", f.TraceID)
	}
	if f.Client != "" {
		q = q.Where("client = ?", f.Client)
	}
	if f.Since != nil {
		q = q.Where("started_at >= ?", *f.Since)
	}
	if f.Before != nil {
		q = q.Where("(started_at, id) < (?, ?)", *f.Before, f.BeforeID)
	}
	rows := []Request{}
	err := q.Order("started_at DESC, id DESC").Limit(f.Limit + 1).Find(&rows).Error
	for i := range rows {
		rows[i].timestampsUTC()
	}
	return rows, err
}
func (l *Ledger) Request(ctx context.Context, id string) (Request, []Attempt, []Request, error) {
	var row Request
	// A snapshot keeps terminal request metadata and attempts consistent with Finish's transaction.
	attempts := []Attempt{}
	children := []Request{}
	err := l.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&requestRow{}).Where("id = ?", id).Take(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrNotFound
			}
			return err
		}
		if err := tx.Model(&attemptRow{}).Where("request_id = ?", id).Order("seq").Find(&attempts).Error; err != nil {
			return err
		}
		return tx.Model(&requestRow{}).Where("parent_request_id = ?", id).Order("started_at, id").Find(&children).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	row.timestampsUTC()
	for i := range attempts {
		attempts[i].StartedAt = attempts[i].StartedAt.UTC()
	}
	for i := range children {
		children[i].timestampsUTC()
	}
	return row, attempts, children, err
}

// timestampsUTC gives management JSON the same timestamp representation on every host.
func (r *Request) timestampsUTC() {
	r.StartedAt = r.StartedAt.UTC()
	if r.FinishedAt != nil {
		finished := r.FinishedAt.UTC()
		r.FinishedAt = &finished
	}
}
