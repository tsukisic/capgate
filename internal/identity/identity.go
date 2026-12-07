// Package identity resolves authenticated callers into ledger ownership.
package identity

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
)

const (
	KBCallerID  = "svc:kb"
	KindClient  = "client"
	KindEndUser = "end_user"
	KindService = "service"
)

type Principal struct {
	ProjectID, ConsumerID, CallerID string
	Kind, PlanID                    string
	ConsumerVersion, PlanVersion    int64
	EntitlementEpoch                int64
	ParentRequestID                 *string
}
type Resolver interface {
	Resolve(*http.Request) (Principal, bool)
}

// MatchesBearer checks an explicitly configured credential. Empty credentials never match.
func MatchesBearer(r *http.Request, token string) bool {
	return token != "" && matchesToken(sha256.Sum256([]byte(r.Header.Get("Authorization"))), token)
}

func matchesToken(actual [sha256.Size]byte, token string) bool {
	expected := sha256.Sum256([]byte("Bearer " + token))
	return subtle.ConstantTimeCompare(expected[:], actual[:]) == 1
}

type contextKey struct{}

func WithContext(ctx context.Context, principal Principal) context.Context {
	return context.WithValue(ctx, contextKey{}, principal)
}

func FromContext(ctx context.Context) Principal {
	return ctx.Value(contextKey{}).(Principal)
}
