// Package entitlement loads the authorization snapshot for an API-key request.
package entitlement

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/tsukisic/capgate/internal/identity"
	"gorm.io/gorm"
)

type Plan struct {
	Capabilities   map[string]json.RawMessage `json:"capabilities"`
	MaxConcurrency int32                      `json:"max_concurrency"`
	TPM            *int32                     `json:"tpm"`
	EnforceBalance bool                       `json:"enforce_balance"`
}

const (
	Read  = "read"
	Write = "write"
)

type Grant struct {
	Mode   string  `json:"mode"`
	Prefix *string `json:"prefix"`
	Tag    *string `json:"tag"`
}

type Snapshot struct {
	Plan   Plan
	Grants []Grant
	// DelegatedCaps is non-nil only for delegated service callbacks; allowed
	// capabilities are the intersection of Plan.Capabilities and DelegatedCaps.
	DelegatedCaps []string
	SlotKey       string
	SlotLimit     int
	// EntitlementEpoch is the authoritative monotonic GREATEST(c.entitlement_epoch, p.entitlement_epoch)
	// read from PostgreSQL, decoupled from wallet version.
	EntitlementEpoch int64
}

func (s *Snapshot) AllowsCapability(name string) bool {
	if _, allowed := s.Plan.Capabilities[name]; !allowed {
		return false
	}
	if s.DelegatedCaps != nil {
		return slices.Contains(s.DelegatedCaps, name)
	}
	return true
}

func (s *Snapshot) AllowsTool(name, mode string) bool {
	if !s.AllowsCapability(name) {
		return false
	}
	for _, grant := range s.Grants {
		if grant.Mode == mode {
			return true
		}
	}
	return false
}

const grantsSubquerySQL = `COALESCE((SELECT jsonb_agg(jsonb_build_object('mode', g.mode, 'prefix', g.prefix, 'tag', g.tag))
		                 FROM capgate.kb_grants g WHERE g.consumer_id = c.id AND g.project_id = c.project_id),
		                '[]'::jsonb) AS grants`

type planColumns struct {
	Capabilities   []byte
	MaxConcurrency int32
	TPM            *int32
	EnforceBalance bool
	Grants         []byte
}

func buildSnapshot(cols planColumns, slotKey string, slotLimit int, epoch int64, delegatedCaps []string) (*Snapshot, error) {
	snapshot := &Snapshot{
		Plan: Plan{
			MaxConcurrency: cols.MaxConcurrency,
			TPM:            cols.TPM,
			EnforceBalance: cols.EnforceBalance,
		},
		DelegatedCaps:    delegatedCaps,
		SlotKey:          slotKey,
		SlotLimit:        slotLimit,
		EntitlementEpoch: epoch,
	}
	if err := json.Unmarshal(cols.Capabilities, &snapshot.Plan.Capabilities); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(cols.Grants, &snapshot.Grants); err != nil {
		return nil, err
	}
	return snapshot, nil
}

func Load(ctx context.Context, db *gorm.DB, principal identity.Principal) (*Snapshot, error) {
	var cols planColumns
	var epoch int64
	// Load the plan and grants from one database snapshot. A concurrent admin
	// change invalidates the authenticated version and the request fails closed.
	err := db.WithContext(ctx).Raw(`
		SELECT p.capabilities, p.max_concurrency, p.tpm, p.enforce_balance,
		       `+grantsSubquerySQL+`,
		       GREATEST(c.entitlement_epoch, p.entitlement_epoch) AS entitlement_epoch
		FROM capgate.consumers c
		JOIN capgate.plans p ON p.id = c.plan_id AND p.project_id = c.project_id
		WHERE c.id = ? AND c.project_id = ? AND c.version = ? AND p.id = ? AND p.version = ?
		  AND c.disabled_at IS NULL`,
		principal.ConsumerID, principal.ProjectID, principal.ConsumerVersion,
		principal.PlanID, principal.PlanVersion).Row().Scan(
		&cols.Capabilities, &cols.MaxConcurrency, &cols.TPM, &cols.EnforceBalance, &cols.Grants, &epoch)
	if err != nil {
		return nil, err
	}
	return buildSnapshot(cols, principal.ConsumerID, int(cols.MaxConcurrency), epoch, nil)
}

// LoadDelegated verifies a delegated consumer's active status and permission
// versions against PostgreSQL in real time, and loads the service slot limit.
func LoadDelegated(ctx context.Context, db *gorm.DB, projectID, consumerID string, consumerVersion, planVersion int64, serviceID string, caps []string) (string, *Snapshot, error) {
	var cols planColumns
	var planID string
	var serviceMaxConcurrency int32
	err := db.WithContext(ctx).Raw(`
		SELECT c.plan_id, p.capabilities, p.max_concurrency, p.tpm, p.enforce_balance,
		       `+grantsSubquerySQL+`,
		       sp.max_concurrency AS service_max_concurrency
		FROM capgate.consumers c
		JOIN capgate.plans p ON p.id = c.plan_id AND p.project_id = c.project_id
		JOIN capgate.consumers sc ON sc.id = ? AND sc.disabled_at IS NULL AND sc.kind = 'service'
		JOIN capgate.plans sp ON sp.id = sc.plan_id AND sp.project_id = sc.project_id
		WHERE c.id = ? AND c.project_id = ? AND c.version = ? AND p.version = ?
		  AND c.disabled_at IS NULL AND c.kind IN ('client', 'end_user')`,
		serviceID, consumerID, projectID, consumerVersion, planVersion).Row().Scan(
		&planID, &cols.Capabilities, &cols.MaxConcurrency, &cols.TPM, &cols.EnforceBalance,
		&cols.Grants, &serviceMaxConcurrency)
	if err != nil {
		return "", nil, err
	}
	delegatedCaps := make([]string, len(caps))
	copy(delegatedCaps, caps)
	snapshot, err := buildSnapshot(cols, serviceID, int(serviceMaxConcurrency), 0, delegatedCaps)
	if err != nil {
		return "", nil, err
	}
	return planID, snapshot, nil
}

type contextKey struct{}

func WithContext(ctx context.Context, snapshot *Snapshot) context.Context {
	return context.WithValue(ctx, contextKey{}, snapshot)
}

func FromContext(ctx context.Context) *Snapshot {
	snapshot, _ := ctx.Value(contextKey{}).(*Snapshot)
	return snapshot
}
