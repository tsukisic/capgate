package identity

import (
	"crypto/sha256"
	"net/http"
	"strings"

	"gorm.io/gorm"
)

type APIKeyResolver struct {
	DB             *gorm.DB
	KBServiceToken string // Set only on the /v1 resolver.
}

func (resolver APIKeyResolver) Resolve(r *http.Request) (Principal, bool) {
	if MatchesBearer(r, resolver.KBServiceToken) {
		return Principal{CallerID: KBCallerID, Kind: KindService}, true
	}
	key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || key == "" {
		return Principal{}, false
	}
	digest := sha256.Sum256([]byte(key))
	var principal Principal
	result := resolver.DB.WithContext(r.Context()).Raw(`
		SELECT c.project_id, c.id AS consumer_id, c.id AS caller_id, c.kind,
		       p.id AS plan_id, c.version AS consumer_version, p.version AS plan_version,
		       GREATEST(c.entitlement_epoch, p.entitlement_epoch) AS entitlement_epoch
		FROM capgate.api_keys k
		JOIN capgate.consumers c ON c.id = k.consumer_id
		JOIN capgate.plans p ON p.id = c.plan_id AND p.project_id = c.project_id
		WHERE k.key_hash = ? AND k.revoked_at IS NULL AND c.disabled_at IS NULL
		  AND c.kind IN ('client', 'end_user')`, digest[:]).Scan(&principal)
	return principal, result.Error == nil && result.RowsAffected == 1
}
