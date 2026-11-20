// Package identity resolves authenticated callers into ledger ownership.
package identity

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
)

type Principal struct{ ProjectID, ConsumerID string }
type Resolver interface {
	Resolve(*http.Request) (Principal, bool)
}
type DefaultResolver struct{ StaticToken string }

func (d DefaultResolver) Resolve(r *http.Request) (Principal, bool) {
	if d.StaticToken != "" {
		expected := sha256.Sum256([]byte("Bearer " + d.StaticToken))
		actual := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		if subtle.ConstantTimeCompare(expected[:], actual[:]) != 1 {
			return Principal{}, false
		}
	}
	return Principal{ProjectID: "default", ConsumerID: "me"}, true
}

type contextKey struct{}

func WithContext(ctx context.Context, principal Principal) context.Context {
	return context.WithValue(ctx, contextKey{}, principal)
}

func FromContext(ctx context.Context) Principal {
	return ctx.Value(contextKey{}).(Principal)
}
