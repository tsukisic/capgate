// Package identity resolves authenticated callers into ledger ownership.
package identity

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"

	"github.com/gin-gonic/gin"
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
func Middleware(resolver Resolver) gin.HandlerFunc {
	return func(c *gin.Context) {
		p, ok := resolver.Resolve(c.Request)
		if !ok {
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}
		c.Set("principal", p)
		c.Next()
	}
}
func From(c *gin.Context) Principal { return c.MustGet("principal").(Principal) }
