package admin

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/tsukisic/gateway/internal/entitlement"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/outbox"
	"github.com/tsukisic/gateway/internal/requestid"
	"github.com/tsukisic/gateway/internal/wallet"
	"gorm.io/gorm"
)

type DLQReplayResult struct {
	ID                  int64     `json:"id"`
	DLQTopic            string    `json:"dlq_topic"`
	SourceTopic         string    `json:"source_topic"`
	SourcePartition     int32     `json:"source_partition"`
	SourceOffset        int64     `json:"source_offset"`
	ConsumerGroup       string    `json:"consumer_group"`
	MessageKey          string    `json:"message_key"`
	Reason              string    `json:"reason"`
	ReplayedAt          time.Time `json:"replayed_at"`
	ReplayCount         int32     `json:"replay_count"`
	LastReplayRequestID string    `json:"last_replay_request_id"`
}

var errInvalidDLQPayload = errors.New("dlq message payload is not valid JSON and cannot be replayed")

type AccessHandler struct {
	db               *gorm.DB
	log              *slog.Logger
	onTopUp          func(ctx context.Context, res wallet.TopUpResult)
	entitlementTopic string
}

func NewAccess(db *gorm.DB, log *slog.Logger) *AccessHandler {
	return &AccessHandler{db: db, log: log}
}

// WithTopUpHook installs a post-commit callback invoked after wallet.TopUp succeeds.
func (h *AccessHandler) WithTopUpHook(fn func(ctx context.Context, res wallet.TopUpResult)) *AccessHandler {
	h.onTopUp = fn
	return h
}

// WithEntitlementTopic overrides the Kafka topic name written to gw.outbox for
// entitlement.v1 broadcasts (defaults to "entitlement.v1").
func (h *AccessHandler) WithEntitlementTopic(topic string) *AccessHandler {
	h.entitlementTopic = topic
	return h
}

func (h *AccessHandler) effectiveEntitlementTopic() string {
	if h.entitlementTopic != "" {
		return h.entitlementTopic
	}
	return "entitlement.v1"
}

type projectInput struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type planInput struct {
	ID             string                     `json:"id"`
	ProjectID      string                     `json:"project_id"`
	Name           string                     `json:"name"`
	Capabilities   map[string]json.RawMessage `json:"capabilities"`
	MaxConcurrency int32                      `json:"max_concurrency"`
	TPM            *int32                     `json:"tpm"`
	EnforceBalance *bool                      `json:"enforce_balance"`
}

type consumerInput struct {
	ID        string `json:"id"`
	ProjectID string `json:"project_id"`
	PlanID    string `json:"plan_id"`
	Name      string `json:"name"`
	Kind      string `json:"kind"`
}

type topUpInput struct {
	Amount *int64 `json:"amount"`
}

var resourceID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`)

func validName(s string) bool {
	return strings.TrimSpace(s) != "" && len(s) <= 1024 && !strings.ContainsRune(s, 0)
}

func accessError(w http.ResponseWriter, code int, message string) {
	writeJSON(w, code, map[string]string{"error": message})
}

func decodeAccess(w http.ResponseWriter, r *http.Request, input any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024*1024))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(input)
	if err == nil {
		err = decoder.Decode(new(any))
		if errors.Is(err, io.EOF) {
			return true
		}
	}
	if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
		accessError(w, http.StatusRequestEntityTooLarge, "request body too large")
	} else {
		accessError(w, http.StatusBadRequest, "expected a single JSON object")
	}
	return false
}

func (h *AccessHandler) databaseError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, sql.ErrNoRows) {
		accessError(w, http.StatusNotFound, "active resource or matching project plan not found")
		return
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch pg.Code {
		case "23505":
			accessError(w, http.StatusConflict, "resource already exists")
			return
		case "23503":
			accessError(w, http.StatusNotFound, "referenced resource not found")
			return
		}
	}
	h.log.Error("admin access mutation failed", "request_id", requestid.FromContext(r.Context()), "error", err)
	accessError(w, http.StatusInternalServerError, "access mutation failed")
}

func (h *AccessHandler) exec(w http.ResponseWriter, r *http.Request, query string, args ...any) bool {
	result := h.db.WithContext(r.Context()).Exec(query, args...)
	if result.Error != nil {
		h.databaseError(w, r, result.Error)
		return false
	}
	if result.RowsAffected == 0 {
		h.databaseError(w, r, sql.ErrNoRows)
		return false
	}
	return true
}

func (h *AccessHandler) CreateProject(w http.ResponseWriter, r *http.Request) {
	var input projectInput
	if !decodeAccess(w, r, &input) {
		return
	}
	if !resourceID.MatchString(input.ID) || !validName(input.Name) {
		accessError(w, http.StatusBadRequest, "valid id and name are required")
		return
	}
	if h.exec(w, r, `INSERT INTO gw.projects (id, name) VALUES (?, ?)`, input.ID, input.Name) {
		writeJSON(w, http.StatusCreated, input)
	}
}

func (input planInput) valid() bool {
	if !validName(input.Name) || input.Capabilities == nil || input.MaxConcurrency <= 0 || (input.TPM != nil && *input.TPM <= 0) {
		return false
	}
	for name, settings := range input.Capabilities {
		if !validName(name) || !strings.HasPrefix(string(settings), "{") {
			return false
		}
	}
	return true
}

func (input planInput) settings() []any {
	// Values were decoded as JSON objects and validated before this call.
	capabilities, _ := json.Marshal(input.Capabilities)
	enforceBalance := input.EnforceBalance == nil || *input.EnforceBalance
	return []any{input.Name, string(capabilities), input.MaxConcurrency, input.TPM, enforceBalance}
}

func (h *AccessHandler) CreatePlan(w http.ResponseWriter, r *http.Request) {
	var input planInput
	if !decodeAccess(w, r, &input) {
		return
	}
	if !resourceID.MatchString(input.ID) || !resourceID.MatchString(input.ProjectID) || !input.valid() {
		accessError(w, http.StatusBadRequest, "valid id, project_id, name, capabilities and limits are required")
		return
	}
	args := append([]any{input.ID, input.ProjectID}, input.settings()...)
	if h.exec(w, r, `
		INSERT INTO gw.plans (id, project_id, name, capabilities, max_concurrency, tpm, enforce_balance)
		VALUES (?, ?, ?, ?::jsonb, ?, ?, ?)`, args...) {
		writeJSON(w, http.StatusCreated, map[string]string{"id": input.ID})
	}
}

func (h *AccessHandler) UpdatePlan(w http.ResponseWriter, r *http.Request, id string) {
	var input planInput
	if !decodeAccess(w, r, &input) {
		return
	}
	if (input.ID != "" && input.ID != id) || !input.valid() {
		accessError(w, http.StatusBadRequest, "valid name, capabilities and limits are required")
		return
	}
	args := append(input.settings(), id, input.ProjectID, input.ProjectID)
	err := h.db.WithContext(r.Context()).Transaction(func(tx *gorm.DB) error {
		var epoch int64
		if err := tx.Raw(`
			UPDATE gw.plans SET name = ?, capabilities = ?::jsonb, max_concurrency = ?, tpm = ?,
			                    enforce_balance = ?, version = version + 1,
			                    entitlement_epoch = nextval('gw.entitlement_epoch_seq')
			WHERE id = ? AND (? = '' OR project_id = ?)
			RETURNING entitlement_epoch`, args...).Row().Scan(&epoch); err != nil {
			return err
		}
		return outbox.InsertTx(tx, h.effectiveEntitlementTopic(), id, outbox.EntitlementEvent{
			EventID:    outbox.NewEventID(),
			ScopeKind:  outbox.EntitlementScopePlan,
			ScopeID:    id,
			PlanID:     id,
			Action:     outbox.EntitlementActionPlanUpdated,
			Epoch:      epoch,
			OccurredAt: time.Now().UTC(),
		})
	})
	if err != nil {
		h.databaseError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *AccessHandler) CreateConsumer(w http.ResponseWriter, r *http.Request) {
	var input consumerInput
	if !decodeAccess(w, r, &input) {
		return
	}
	if input.Kind == "" {
		input.Kind = identity.KindClient
	}
	if !resourceID.MatchString(input.ID) || !resourceID.MatchString(input.ProjectID) ||
		!resourceID.MatchString(input.PlanID) || !validName(input.Name) ||
		(input.Kind != identity.KindClient && input.Kind != identity.KindEndUser) {
		accessError(w, http.StatusBadRequest, "valid id, project_id, plan_id, name and consumer kind are required")
		return
	}
	err := h.db.WithContext(r.Context()).Transaction(func(tx *gorm.DB) error {
		result := tx.Exec(`
			INSERT INTO gw.consumers (id, project_id, plan_id, kind, name)
			SELECT ?, project_id, id, ?, ? FROM gw.plans WHERE id = ? AND project_id = ?`,
			input.ID, input.Kind, input.Name, input.PlanID, input.ProjectID)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return sql.ErrNoRows
		}
		return tx.Exec(`INSERT INTO gw.wallets (consumer_id, balance) VALUES (?, 0)`, input.ID).Error
	})
	if err != nil {
		h.databaseError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, input)
}

func (h *AccessHandler) TopUpConsumer(w http.ResponseWriter, r *http.Request, consumerID string) {
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || !wallet.ValidIdempotencyKey(keys[0]) {
		accessError(w, http.StatusBadRequest, "a single valid Idempotency-Key header is required")
		return
	}
	var input topUpInput
	if !decodeAccess(w, r, &input) {
		return
	}
	if input.Amount == nil {
		accessError(w, http.StatusBadRequest, "positive integer amount is required")
		return
	}
	result, err := wallet.TopUp(r.Context(), h.db, consumerID, keys[0], *input.Amount)
	if err != nil {
		switch {
		case errors.Is(err, wallet.ErrInvalidAmount), errors.Is(err, wallet.ErrInvalidIdempotencyKey), errors.Is(err, wallet.ErrBalanceOverflow):
			accessError(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, wallet.ErrIdempotencyConflict):
			accessError(w, http.StatusConflict, err.Error())
		case errors.Is(err, wallet.ErrNotFound):
			accessError(w, http.StatusNotFound, err.Error())
		default:
			h.databaseError(w, r, err)
		}
		return
	}
	if h.onTopUp != nil {
		h.onTopUp(r.Context(), result)
	}
	status := http.StatusCreated
	if result.Replayed {
		status = http.StatusOK
	}
	writeJSON(w, status, result)
}

func (h *AccessHandler) DisableConsumer(w http.ResponseWriter, r *http.Request, id string) {
	err := h.db.WithContext(r.Context()).Transaction(func(tx *gorm.DB) error {
		var epoch int64
		if err := tx.Raw(`
			UPDATE gw.consumers SET disabled_at = now(), version = version + 1,
			                        entitlement_epoch = nextval('gw.entitlement_epoch_seq')
			WHERE id = ? AND disabled_at IS NULL AND kind IN ('client', 'end_user')
			RETURNING entitlement_epoch`, id).Row().Scan(&epoch); err != nil {
			return err
		}
		return outbox.InsertTx(tx, h.effectiveEntitlementTopic(), id, outbox.EntitlementEvent{
			EventID:    outbox.NewEventID(),
			ScopeKind:  outbox.EntitlementScopeConsumer,
			ScopeID:    id,
			ConsumerID: id,
			Action:     outbox.EntitlementActionConsumerDisabled,
			Epoch:      epoch,
			OccurredAt: time.Now().UTC(),
		})
	})
	if err != nil {
		h.databaseError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *AccessHandler) IssueKey(w http.ResponseWriter, r *http.Request, consumerID string) {
	key := "gw_" + rand.Text()
	id, prefix := rand.Text(), key[:11]
	digest := sha256.Sum256([]byte(key))
	if h.exec(w, r, `
		INSERT INTO gw.api_keys (id, consumer_id, key_hash, key_prefix)
		SELECT ?, id, ?, ? FROM gw.consumers
		WHERE id = ? AND disabled_at IS NULL AND kind IN ('client', 'end_user')`, id, digest[:], prefix, consumerID) {
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusCreated, map[string]string{"key": key, "id": id, "prefix": prefix})
	}
}

func (h *AccessHandler) RevokeKey(w http.ResponseWriter, r *http.Request, id string) {
	err := h.db.WithContext(r.Context()).Transaction(func(tx *gorm.DB) error {
		var (
			consumerID string
			keyHash    string
			epoch      int64
		)
		if err := tx.Raw(`
			WITH revoked AS (
				UPDATE gw.api_keys SET revoked_at = now()
				WHERE id = ? AND revoked_at IS NULL
				RETURNING consumer_id, encode(key_hash, 'hex') AS key_hash
			)
			UPDATE gw.consumers c
			SET version = c.version + 1,
			    entitlement_epoch = nextval('gw.entitlement_epoch_seq')
			FROM revoked
			WHERE c.id = revoked.consumer_id
			RETURNING revoked.consumer_id, revoked.key_hash, c.entitlement_epoch`, id).Row().Scan(&consumerID, &keyHash, &epoch); err != nil {
			return err
		}
		return outbox.InsertTx(tx, h.effectiveEntitlementTopic(), consumerID, outbox.EntitlementEvent{
			EventID:    outbox.NewEventID(),
			ScopeKind:  outbox.EntitlementScopeConsumer,
			ScopeID:    consumerID,
			ConsumerID: consumerID,
			KeyHash:    keyHash,
			Action:     outbox.EntitlementActionKeyRevoked,
			Epoch:      epoch,
			OccurredAt: time.Now().UTC(),
		})
	})
	if err != nil {
		h.databaseError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *AccessHandler) AddGrant(w http.ResponseWriter, r *http.Request, consumerID string) {
	var input entitlement.Grant
	if !decodeAccess(w, r, &input) {
		return
	}
	if !validGrant(input) {
		accessError(w, http.StatusBadRequest, "grants require read or write mode and a prefix or read-only tag")
		return
	}
	var id int64
	err := h.db.WithContext(r.Context()).Transaction(func(tx *gorm.DB) error {
		var (
			cid   string
			epoch int64
		)
		if err := tx.Raw(`
			WITH added AS (
				INSERT INTO gw.kb_grants (project_id, consumer_id, mode, prefix, tag)
				SELECT project_id, id, ?, ?, ? FROM gw.consumers
				WHERE id = ? AND disabled_at IS NULL AND kind IN ('client', 'end_user')
				RETURNING id, consumer_id
			)
			UPDATE gw.consumers c
			SET version = c.version + 1,
			    entitlement_epoch = nextval('gw.entitlement_epoch_seq')
			FROM added
			WHERE c.id = added.consumer_id
			RETURNING added.id, added.consumer_id, c.entitlement_epoch`,
			input.Mode, input.Prefix, input.Tag, consumerID).Row().Scan(&id, &cid, &epoch); err != nil {
			return err
		}
		return outbox.InsertTx(tx, h.effectiveEntitlementTopic(), cid, outbox.EntitlementEvent{
			EventID:    outbox.NewEventID(),
			ScopeKind:  outbox.EntitlementScopeConsumer,
			ScopeID:    cid,
			ConsumerID: cid,
			Action:     outbox.EntitlementActionGrantAdded,
			Epoch:      epoch,
			OccurredAt: time.Now().UTC(),
		})
	})
	if err != nil {
		h.databaseError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]int64{"id": id})
}

func validGrant(grant entitlement.Grant) bool {
	if grant.Mode != entitlement.Read && grant.Mode != entitlement.Write {
		return false
	}
	if grant.Prefix == nil && grant.Tag == nil {
		return false
	}
	if grant.Prefix != nil && *grant.Prefix != "" && !validName(*grant.Prefix) {
		return false
	}
	return grant.Tag == nil || (grant.Mode == entitlement.Read && validName(*grant.Tag))
}

func (h *AccessHandler) DeleteGrant(w http.ResponseWriter, r *http.Request, rawID string) {
	id, err := strconv.ParseInt(rawID, 10, 64)
	if err != nil || id <= 0 {
		accessError(w, http.StatusBadRequest, "invalid grant id")
		return
	}
	err = h.db.WithContext(r.Context()).Transaction(func(tx *gorm.DB) error {
		var (
			cid   string
			epoch int64
		)
		if err := tx.Raw(`
			WITH removed AS (
				DELETE FROM gw.kb_grants WHERE id = ? RETURNING consumer_id
			)
			UPDATE gw.consumers c
			SET version = c.version + 1,
			    entitlement_epoch = nextval('gw.entitlement_epoch_seq')
			FROM removed
			WHERE c.id = removed.consumer_id
			RETURNING removed.consumer_id, c.entitlement_epoch`, id).Row().Scan(&cid, &epoch); err != nil {
			return err
		}
		return outbox.InsertTx(tx, h.effectiveEntitlementTopic(), cid, outbox.EntitlementEvent{
			EventID:    outbox.NewEventID(),
			ScopeKind:  outbox.EntitlementScopeConsumer,
			ScopeID:    cid,
			ConsumerID: cid,
			Action:     outbox.EntitlementActionGrantDeleted,
			Epoch:      epoch,
			OccurredAt: time.Now().UTC(),
		})
	})
	if err != nil {
		h.databaseError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *AccessHandler) ReplayDLQMessage(w http.ResponseWriter, r *http.Request, topic, rawID string) {
	if topic == "" || len(topic) > 256 || strings.ContainsAny(topic, " \t\r\n\x00") {
		accessError(w, http.StatusBadRequest, "invalid dlq topic")
		return
	}
	id, err := strconv.ParseInt(rawID, 10, 64)
	if err != nil || id <= 0 {
		accessError(w, http.StatusBadRequest, "invalid dlq message id")
		return
	}

	reqID := requestid.FromContext(r.Context())
	var res DLQReplayResult
	err = h.db.WithContext(r.Context()).Transaction(func(tx *gorm.DB) error {
		var payload string
		err := tx.Raw(`
			SELECT id, dlq_topic, source_topic, source_partition, source_offset,
			       consumer_group, message_key, payload, reason
			FROM gw.dlq_messages
			WHERE dlq_topic = ? AND id = ?
			FOR UPDATE`, topic, id).Row().Scan(
			&res.ID, &res.DLQTopic, &res.SourceTopic, &res.SourcePartition, &res.SourceOffset,
			&res.ConsumerGroup, &res.MessageKey, &payload, &res.Reason,
		)
		if err != nil {
			return err
		}
		if !json.Valid([]byte(payload)) {
			return errInvalidDLQPayload
		}
		if err := outbox.InsertRawTx(tx, res.SourceTopic, res.MessageKey, []byte(payload)); err != nil {
			return err
		}
		var lastReqID sql.NullString
		if err := tx.Raw(`
			UPDATE gw.dlq_messages
			SET replayed_at = now(),
			    replay_count = replay_count + 1,
			    last_replay_request_id = ?
			WHERE id = ?
			RETURNING replayed_at, replay_count, last_replay_request_id`,
			reqID, id).Row().Scan(&res.ReplayedAt, &res.ReplayCount, &lastReqID); err != nil {
			return err
		}
		res.ReplayedAt = res.ReplayedAt.UTC()
		res.LastReplayRequestID = lastReqID.String
		return nil
	})
	if err != nil {
		if errors.Is(err, errInvalidDLQPayload) {
			accessError(w, http.StatusBadRequest, err.Error())
			return
		}
		h.databaseError(w, r, err)
		return
	}
	writeJSON(w, http.StatusAccepted, res)
}
