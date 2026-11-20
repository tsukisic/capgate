// Package identity resolves authenticated callers into ledger ownership.
package identity

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
)

const KBCallerID = "svc:kb"

type Principal struct {
	ProjectID, ConsumerID, CallerID string
	ParentRequestID                 *string
}
type Resolver interface {
	Resolve(*http.Request) (Principal, bool)
}
type DefaultResolver struct {
	StaticToken    string
	KBServiceToken string
}

func (d DefaultResolver) Resolve(r *http.Request) (Principal, bool) {
	actual := sha256.Sum256([]byte(r.Header.Get("Authorization")))
	if d.KBServiceToken != "" && matchesToken(actual, d.KBServiceToken) {
		return Principal{CallerID: KBCallerID}, true
	}
	if d.StaticToken != "" && !matchesToken(actual, d.StaticToken) {
		return Principal{}, false
	}
	return Principal{ProjectID: "default", ConsumerID: "me"}, true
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
