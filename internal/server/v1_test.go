package server

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/capgate/internal/identity"
)

// testStaticResolver is a test-only Resolver for handler unit tests that do not
// exercise PostgreSQL API-key lookup. Production code always uses APIKeyResolver.
type testStaticResolver struct {
	StaticToken    string
	KBServiceToken string
}

func (d testStaticResolver) Resolve(r *http.Request) (identity.Principal, bool) {
	if d.KBServiceToken != "" && identity.MatchesBearer(r, d.KBServiceToken) {
		return identity.Principal{CallerID: identity.KBCallerID, Kind: identity.KindService}, true
	}
	if d.StaticToken != "" && !identity.MatchesBearer(r, d.StaticToken) {
		return identity.Principal{}, false
	}
	return identity.Principal{ProjectID: "default", ConsumerID: "me", Kind: identity.KindClient}, true
}

func mountTestV1(router *gin.Engine, entries *V1) {
	group := router.Group("/v1", Authenticate(testStaticResolver{}))
	entries.Register(group)
}
