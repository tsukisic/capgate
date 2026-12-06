// Package delegation issues and verifies single-hop EdDSA JWT tokens for
// Gateway -> kb_service -> Gateway delegated callbacks.
package delegation

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/tsukisic/capgate/internal/identity"
)

const (
	Issuer           = "capgate"
	AudienceKB       = identity.KBCallerID
	MetadataKey      = "x-delegation"
	HeaderOnBehalfOf = "X-On-Behalf-Of"

	IngestTTL   = 24 * time.Hour
	SearchGrace = 5 * time.Second

	CapEmbedDefault  = "embed-default"
	CapRerankDefault = "rerank-default"
)

// ErrInvalidToken indicates a malformed, expired, tampered, or disallowed delegation token.
var ErrInvalidToken = errors.New("invalid delegation token")

// ACLMode distinguishes unrestricted access, an explicit rule set, and total denial.
type ACLMode string

const (
	ACLUnrestricted ACLMode = "unrestricted"
	ACLExplicit     ACLMode = "explicit"
	ACLDenyAll      ACLMode = "deny_all"
)

// ReadRule preserves one (prefix, tags) read grant pairing.
type ReadRule struct {
	Prefix *string  `json:"prefix,omitempty"`
	Tags   []string `json:"tags,omitempty"`
}

// ReadACL describes document visibility for read RPCs.
type ReadACL struct {
	Mode  ACLMode    `json:"mode"`
	Rules []ReadRule `json:"rules,omitempty"`
}

// WriteACL describes allowed path prefixes for write RPCs.
type WriteACL struct {
	Mode     ACLMode  `json:"mode"`
	Prefixes []string `json:"prefixes,omitempty"`
}

// ACL carries explicit three-state read and write document permissions.
type ACL struct {
	Read  ReadACL  `json:"read"`
	Write WriteACL `json:"write"`
}

// Validate enforces the three-state invariant so empty explicit lists fail closed.
func (a ACL) Validate() error {
	switch a.Read.Mode {
	case ACLUnrestricted, ACLDenyAll:
		if len(a.Read.Rules) != 0 {
			return errors.New("read ACL rules require explicit mode")
		}
	case ACLExplicit:
		if len(a.Read.Rules) == 0 {
			return errors.New("explicit read ACL requires at least one rule")
		}
		for _, rule := range a.Read.Rules {
			hasPrefix := rule.Prefix != nil && *rule.Prefix != ""
			hasTags := len(rule.Tags) > 0
			if !hasPrefix && !hasTags {
				return errors.New("explicit read ACL rule requires non-empty prefix or tags")
			}
			for _, tag := range rule.Tags {
				if strings.TrimSpace(tag) == "" {
					return errors.New("explicit read ACL tag must be non-empty")
				}
			}
		}
	default:
		return errors.New("invalid read ACL mode")
	}

	switch a.Write.Mode {
	case ACLUnrestricted, ACLDenyAll:
		if len(a.Write.Prefixes) != 0 {
			return errors.New("write ACL prefixes require explicit mode")
		}
	case ACLExplicit:
		if len(a.Write.Prefixes) == 0 {
			return errors.New("explicit write ACL requires at least one prefix")
		}
		if slices.Contains(a.Write.Prefixes, "") {
			return errors.New("explicit write ACL prefix must be non-empty")
		}
	default:
		return errors.New("invalid write ACL mode")
	}
	return nil
}

// ACLFromGrants maps capgate.kb_grants rows into a three-state ACL. Missing grants
// for either mode always map to deny_all, never unrestricted.
func ACLFromGrants(grants []entitlement.Grant) ACL {
	acl := ACL{
		Read:  ReadACL{Mode: ACLDenyAll},
		Write: WriteACL{Mode: ACLDenyAll},
	}
	readUnrestricted := false
	writeUnrestricted := false
	var readRules []ReadRule
	var writePrefixes []string

	for _, grant := range grants {
		switch grant.Mode {
		case entitlement.Read:
			if grant.Prefix != nil && *grant.Prefix == "" && grant.Tag == nil {
				readUnrestricted = true
				continue
			}
			var rule ReadRule
			if grant.Prefix != nil && *grant.Prefix != "" {
				rule.Prefix = new(*grant.Prefix)
			}
			if grant.Tag != nil && *grant.Tag != "" {
				rule.Tags = []string{*grant.Tag}
			}
			if rule.Prefix != nil || len(rule.Tags) > 0 {
				readRules = append(readRules, rule)
			}
		case entitlement.Write:
			if grant.Prefix == nil {
				continue
			}
			if *grant.Prefix == "" {
				writeUnrestricted = true
				continue
			}
			if !slices.Contains(writePrefixes, *grant.Prefix) {
				writePrefixes = append(writePrefixes, *grant.Prefix)
			}
		}
	}

	if readUnrestricted {
		acl.Read = ReadACL{Mode: ACLUnrestricted}
	} else if len(readRules) > 0 {
		acl.Read = ReadACL{Mode: ACLExplicit, Rules: readRules}
	}
	if writeUnrestricted {
		acl.Write = WriteACL{Mode: ACLUnrestricted}
	} else if len(writePrefixes) > 0 {
		acl.Write = WriteACL{Mode: ACLExplicit, Prefixes: writePrefixes}
	}
	return acl
}

// PermVersion records both consumer and plan permission versions at issuance time.
type PermVersion struct {
	Consumer int64 `json:"consumer"`
	Plan     int64 `json:"plan"`
}

// Claims is the EdDSA JWT payload for single-hop delegation.
type Claims struct {
	jwt.RegisteredClaims
	Audience    string      `json:"aud"`
	ProjectID   string      `json:"pid"`
	RequestID   string      `json:"rid"`
	TraceID     string      `json:"tid"`
	ACL         ACL         `json:"acl"`
	Caps        []string    `json:"caps"`
	PermVersion PermVersion `json:"perm_ver"`
}

// GetAudience implements jwt.Claims using the strict single-target audience field.
func (c Claims) GetAudience() (jwt.ClaimStrings, error) {
	if c.Audience == "" {
		return nil, nil
	}
	return jwt.ClaimStrings{c.Audience}, nil
}

// IssueParams holds the inputs needed to mint one delegation token.
type IssueParams struct {
	ConsumerID  string
	ProjectID   string
	RequestID   string
	TraceID     string
	ACL         ACL
	Caps        []string
	PermVersion PermVersion
	ExpiresAt   time.Time
}

// Signer mints EdDSA delegation tokens with a fixed key ID.
type Signer struct {
	keyID      string
	privateKey ed25519.PrivateKey
	now        func() time.Time
}

// NewSigner constructs an EdDSA signer after validating the key ID and private key.
func NewSigner(keyID string, privateKey ed25519.PrivateKey) (*Signer, error) {
	if keyID == "" || strings.TrimSpace(keyID) != keyID {
		return nil, errors.New("delegation key ID must be non-empty without surrounding whitespace")
	}
	if len(privateKey) != ed25519.PrivateKeySize {
		return nil, errors.New("invalid Ed25519 private key length")
	}
	keyCopy := make(ed25519.PrivateKey, len(privateKey))
	copy(keyCopy, privateKey)
	return &Signer{keyID: keyID, privateKey: keyCopy, now: time.Now}, nil
}

// Sign mints a signed EdDSA JWT with fixed alg=EdDSA, typ=JWT, and kid header.
func (s *Signer) Sign(params IssueParams) (string, error) {
	if s == nil {
		return "", errors.New("delegation signer is nil")
	}
	if params.ConsumerID == "" || params.ProjectID == "" || params.RequestID == "" {
		return "", errors.New("delegation requires consumer_id, project_id and request_id")
	}
	if params.PermVersion.Consumer <= 0 || params.PermVersion.Plan <= 0 {
		return "", errors.New("delegation requires positive consumer and plan versions")
	}
	if params.ExpiresAt.IsZero() {
		return "", errors.New("delegation requires an expiration time")
	}
	if err := params.ACL.Validate(); err != nil {
		return "", fmt.Errorf("delegation acl: %w", err)
	}
	caps := make([]string, len(params.Caps))
	copy(caps, params.Caps)
	now := s.now()
	claims := Claims{
		Issuer:      Issuer,
		Subject:     params.ConsumerID,
		IssuedAt:    jwt.NewNumericDate(now),
		ExpiresAt:   jwt.NewNumericDate(params.ExpiresAt),
		Audience:    AudienceKB,
		ProjectID:   params.ProjectID,
		RequestID:   params.RequestID,
		TraceID:     params.TraceID,
		ACL:         params.ACL,
		Caps:        caps,
		PermVersion: params.PermVersion,
	}
	token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	token.Header["kid"] = s.keyID
	return token.SignedString(s.privateKey)
}

// Verifier checks EdDSA delegation tokens against the active and rotated public keys.
type Verifier struct {
	keys map[string]ed25519.PublicKey
	now  func() time.Time
}

// NewVerifier registers the current public key and optional rotation-window old public keys.
func NewVerifier(currentKeyID string, currentPublicKey ed25519.PublicKey, oldPublicKeys map[string]ed25519.PublicKey) (*Verifier, error) {
	if currentKeyID == "" || strings.TrimSpace(currentKeyID) != currentKeyID {
		return nil, errors.New("delegation key ID must be non-empty without surrounding whitespace")
	}
	if len(currentPublicKey) != ed25519.PublicKeySize {
		return nil, errors.New("invalid Ed25519 public key length")
	}
	keys := make(map[string]ed25519.PublicKey, 1+len(oldPublicKeys))
	currentCopy := make(ed25519.PublicKey, len(currentPublicKey))
	copy(currentCopy, currentPublicKey)
	keys[currentKeyID] = currentCopy
	for kid, key := range oldPublicKeys {
		if kid == "" || strings.TrimSpace(kid) != kid {
			return nil, errors.New("old delegation key ID must be non-empty without surrounding whitespace")
		}
		if kid == currentKeyID {
			return nil, fmt.Errorf("old delegation key ID %q duplicates current key ID", kid)
		}
		if len(key) != ed25519.PublicKeySize {
			return nil, fmt.Errorf("invalid Ed25519 public key length for kid %q", kid)
		}
		keyCopy := make(ed25519.PublicKey, len(key))
		copy(keyCopy, key)
		keys[kid] = keyCopy
	}
	return &Verifier{keys: keys, now: time.Now}, nil
}

// Verify strictly validates alg=EdDSA, typ=JWT, kid, signature, iss, single aud, exp and required claims.
func (v *Verifier) Verify(raw string) (Claims, error) {
	if v == nil || strings.TrimSpace(raw) == "" {
		return Claims{}, ErrInvalidToken
	}
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{jwt.SigningMethodEdDSA.Alg()}),
		jwt.WithIssuer(Issuer),
		jwt.WithAudience(AudienceKB),
		jwt.WithExpirationRequired(),
		jwt.WithTimeFunc(v.now),
	)
	var claims Claims
	token, err := parser.ParseWithClaims(raw, &claims, func(token *jwt.Token) (any, error) {
		if token.Method != jwt.SigningMethodEdDSA {
			return nil, ErrInvalidToken
		}
		typ, ok := token.Header["typ"].(string)
		if !ok || typ != "JWT" {
			return nil, ErrInvalidToken
		}
		kid, ok := token.Header["kid"].(string)
		if !ok || kid == "" {
			return nil, ErrInvalidToken
		}
		key, exists := v.keys[kid]
		if !exists {
			return nil, ErrInvalidToken
		}
		return key, nil
	})
	if err != nil || token == nil || !token.Valid {
		return Claims{}, ErrInvalidToken
	}
	if claims.Issuer != Issuer || claims.Audience != AudienceKB || claims.Subject == "" ||
		claims.ProjectID == "" || claims.RequestID == "" ||
		claims.PermVersion.Consumer <= 0 || claims.PermVersion.Plan <= 0 ||
		claims.ExpiresAt == nil || claims.ExpiresAt.IsZero() || claims.Caps == nil {
		return Claims{}, ErrInvalidToken
	}
	if err := claims.ACL.Validate(); err != nil {
		return Claims{}, ErrInvalidToken
	}
	return claims, nil
}

// ClonePublicKeys returns a shallow copy of the key map for tests or wiring.
func ClonePublicKeys(src map[string]ed25519.PublicKey) map[string]ed25519.PublicKey {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]ed25519.PublicKey, len(src))
	maps.Copy(dst, src)
	return dst
}

// CapsForSearch returns the capability ceiling for retrieval RPCs.
func CapsForSearch() []string { return []string{CapEmbedDefault, CapRerankDefault} }

// CapsForIngest returns the capability ceiling for document ingestion RPCs.
func CapsForIngest() []string { return []string{CapEmbedDefault} }

// CapsNone returns an empty capability list for RPCs that must not call back models.
func CapsNone() []string { return []string{} }

type tokenContextKey struct{}

// WithToken attaches a signed delegation token to ctx for outgoing gRPC calls.
func WithToken(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, tokenContextKey{}, token)
}

// TokenFromContext retrieves an attached delegation token from ctx.
func TokenFromContext(ctx context.Context) (string, bool) {
	token, ok := ctx.Value(tokenContextKey{}).(string)
	return token, ok && token != ""
}
