// Package entitlement loads the authorization snapshot for an API-key request.
package entitlement

import (
	"context"
	"encoding/json"

	"github.com/tsukisic/gateway/internal/identity"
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
}

func (s *Snapshot) AllowsCapability(name string) bool {
	_, allowed := s.Plan.Capabilities[name]
	return allowed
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

func Load(ctx context.Context, db *gorm.DB, principal identity.Principal) (*Snapshot, error) {
	var row struct {
		Capabilities   []byte
		MaxConcurrency int32
		TPM            *int32
		EnforceBalance bool
		Grants         []byte
	}
	// Load the plan and grants from one database snapshot. A concurrent admin
	// change invalidates the authenticated version and the request fails closed.
	err := db.WithContext(ctx).Raw(`
		SELECT p.capabilities, p.max_concurrency, p.tpm, p.enforce_balance,
		       COALESCE((SELECT jsonb_agg(jsonb_build_object('mode', g.mode, 'prefix', g.prefix, 'tag', g.tag))
		                 FROM gw.kb_grants g WHERE g.consumer_id = c.id AND g.project_id = c.project_id),
		                '[]'::jsonb) AS grants
		FROM gw.consumers c
		JOIN gw.plans p ON p.id = c.plan_id AND p.project_id = c.project_id
		WHERE c.id = ? AND c.project_id = ? AND c.version = ? AND p.id = ? AND p.version = ?
		  AND c.disabled_at IS NULL`,
		principal.ConsumerID, principal.ProjectID, principal.ConsumerVersion,
		principal.PlanID, principal.PlanVersion).Row().Scan(
		&row.Capabilities, &row.MaxConcurrency, &row.TPM, &row.EnforceBalance, &row.Grants)
	if err != nil {
		return nil, err
	}
	snapshot := &Snapshot{Plan: Plan{
		MaxConcurrency: row.MaxConcurrency, TPM: row.TPM, EnforceBalance: row.EnforceBalance,
	}}
	if err := json.Unmarshal(row.Capabilities, &snapshot.Plan.Capabilities); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(row.Grants, &snapshot.Grants); err != nil {
		return nil, err
	}
	return snapshot, nil
}

type contextKey struct{}

func WithContext(ctx context.Context, snapshot *Snapshot) context.Context {
	return context.WithValue(ctx, contextKey{}, snapshot)
}

func FromContext(ctx context.Context) *Snapshot {
	snapshot, _ := ctx.Value(contextKey{}).(*Snapshot)
	return snapshot
}
