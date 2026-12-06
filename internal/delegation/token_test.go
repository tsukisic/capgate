package delegation

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/tsukisic/capgate/internal/entitlement"
)

func mustKeyPair(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return pub, priv
}

func TestSignVerifyAndClaims(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	pub, priv := mustKeyPair(t)
	signer, err := NewSigner("k1", priv)
	if err != nil {
		t.Fatal(err)
	}
	signer.now = func() time.Time { return now }
	verifier, err := NewVerifier("k1", pub, nil)
	if err != nil {
		t.Fatal(err)
	}
	verifier.now = func() time.Time { return now }

	grants := []entitlement.Grant{
		{Mode: entitlement.Read, Prefix: new("alpha/"), Tag: new("ops")},
		{Mode: entitlement.Read, Prefix: new("shared/")},
	}
	acl := ACLFromGrants(grants)
	raw, err := signer.Sign(IssueParams{
		ConsumerID:  "alice",
		ProjectID:   "alpha",
		RequestID:   "req-1",
		TraceID:     "4bf92f3577b34da6a3ce929d0e0e4736",
		ACL:         acl,
		Caps:        CapsForSearch(),
		PermVersion: PermVersion{Consumer: 3, Plan: 2},
		ExpiresAt:   now.Add(20 * time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}

	parts := strings.Split(raw, ".")
	if len(parts) != 3 {
		t.Fatalf("expected compact JWT, got %d parts", len(parts))
	}
	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		t.Fatal(err)
	}
	var header map[string]any
	if err := json.Unmarshal(headerBytes, &header); err != nil {
		t.Fatal(err)
	}
	if header["alg"] != "EdDSA" || header["typ"] != "JWT" || header["kid"] != "k1" {
		t.Fatalf("unexpected header: %+v", header)
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]any
	if err := json.Unmarshal(payloadBytes, &payload); err != nil {
		t.Fatal(err)
	}
	if payload["iss"] != Issuer || payload["aud"] != AudienceKB || payload["sub"] != "alice" ||
		payload["pid"] != "alpha" || payload["rid"] != "req-1" || payload["tid"] != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("unexpected raw payload: %+v", payload)
	}

	claims, err := verifier.Verify(raw)
	if err != nil {
		t.Fatal(err)
	}
	if claims.Issuer != Issuer || claims.Audience != AudienceKB || claims.Subject != "alice" ||
		claims.ProjectID != "alpha" || claims.RequestID != "req-1" ||
		claims.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" ||
		!slices.Equal(claims.Caps, []string{CapEmbedDefault, CapRerankDefault}) ||
		claims.PermVersion != (PermVersion{Consumer: 3, Plan: 2}) ||
		claims.ACL.Read.Mode != ACLExplicit || len(claims.ACL.Read.Rules) != 2 ||
		claims.ACL.Write.Mode != ACLDenyAll {
		t.Fatalf("unexpected claims: %+v", claims)
	}

	// Empty caps must serialize as [] (not null) and verify cleanly.
	noneToken, err := signer.Sign(IssueParams{
		ConsumerID:  "alice",
		ProjectID:   "alpha",
		RequestID:   "req-2",
		ACL:         ACLFromGrants(nil),
		Caps:        nil,
		PermVersion: PermVersion{Consumer: 1, Plan: 1},
		ExpiresAt:   now.Add(20 * time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	noneClaims, err := verifier.Verify(noneToken)
	if err != nil {
		t.Fatalf("empty caps token rejected: %v", err)
	}
	if noneClaims.Caps == nil || len(noneClaims.Caps) != 0 ||
		noneClaims.ACL.Read.Mode != ACLDenyAll || noneClaims.ACL.Write.Mode != ACLDenyAll {
		t.Fatalf("unexpected empty-caps claims: %+v", noneClaims)
	}
}

func TestVerifyRejectionsAndRotation(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	oldPub, oldPriv := mustKeyPair(t)
	newPub, newPriv := mustKeyPair(t)
	otherPub, otherPriv := mustKeyPair(t)
	_ = otherPub

	oldSigner, err := NewSigner("k0", oldPriv)
	if err != nil {
		t.Fatal(err)
	}
	oldSigner.now = func() time.Time { return now }
	newSigner, err := NewSigner("k1", newPriv)
	if err != nil {
		t.Fatal(err)
	}
	newSigner.now = func() time.Time { return now }
	unknownSigner, err := NewSigner("k-unknown", otherPriv)
	if err != nil {
		t.Fatal(err)
	}
	unknownSigner.now = func() time.Time { return now }

	verifier, err := NewVerifier("k1", newPub, map[string]ed25519.PublicKey{"k0": oldPub})
	if err != nil {
		t.Fatal(err)
	}
	verifier.now = func() time.Time { return now }

	validParams := IssueParams{
		ConsumerID:  "alice",
		ProjectID:   "alpha",
		RequestID:   "req-1",
		TraceID:     "trace-1",
		ACL:         ACL{Read: ReadACL{Mode: ACLDenyAll}, Write: WriteACL{Mode: ACLDenyAll}},
		Caps:        CapsForIngest(),
		PermVersion: PermVersion{Consumer: 1, Plan: 1},
		ExpiresAt:   now.Add(time.Hour),
	}

	// Rotation: old key verifies while present in oldPublicKeys.
	oldToken, err := oldSigner.Sign(validParams)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.Verify(oldToken); err != nil {
		t.Fatalf("old rotated key should verify: %v", err)
	}
	verifierWithoutOld, err := NewVerifier("k1", newPub, nil)
	if err != nil {
		t.Fatal(err)
	}
	verifierWithoutOld.now = func() time.Time { return now }
	if _, err := verifierWithoutOld.Verify(oldToken); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("expected rejection after old key removed, got %v", err)
	}

	// Unknown kid rejected.
	unknownToken, err := unknownSigner.Sign(validParams)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.Verify(unknownToken); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("expected unknown kid rejection, got %v", err)
	}

	// Valid current token for tampering tests.
	goodToken, err := newSigner.Sign(validParams)
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(goodToken, ".")
	// Tamper payload.
	tamperedPayload := base64.RawURLEncoding.EncodeToString([]byte(`{"iss":"capgate","aud":"svc:kb","sub":"mallory","pid":"alpha","rid":"req-1","tid":"","acl":{"read":{"mode":"unrestricted"},"write":{"mode":"unrestricted"}},"caps":["embed-default"],"perm_ver":{"consumer":1,"plan":1},"exp":1900000000}`))
	tampered := parts[0] + "." + tamperedPayload + "." + parts[2]

	// Expired token.
	expiredParams := validParams
	expiredParams.ExpiresAt = now.Add(-time.Second)
	expiredToken, err := newSigner.Sign(expiredParams)
	if err != nil {
		t.Fatal(err)
	}

	// alg=none token.
	noneHeader := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT","kid":"k1"}`))
	noneAlgToken := noneHeader + "." + parts[1] + "."

	// alg=HS256 token.
	hsClaims := jwt.MapClaims{
		"iss": Issuer, "aud": AudienceKB, "sub": "alice", "pid": "alpha", "rid": "req-1",
		"acl":      map[string]any{"read": map[string]any{"mode": "deny_all"}, "write": map[string]any{"mode": "deny_all"}},
		"caps":     []string{"embed-default"},
		"perm_ver": map[string]any{"consumer": 1, "plan": 1},
		"exp":      now.Add(time.Hour).Unix(),
	}
	hsTok := jwt.NewWithClaims(jwt.SigningMethodHS256, hsClaims)
	hsTok.Header["kid"] = "k1"
	hsToken, err := hsTok.SignedString([]byte(newPub))
	if err != nil {
		t.Fatal(err)
	}

	// alg=RS256 token.
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	rsTok := jwt.NewWithClaims(jwt.SigningMethodRS256, hsClaims)
	rsTok.Header["kid"] = "k1"
	rsToken, err := rsTok.SignedString(rsaKey)
	if err != nil {
		t.Fatal(err)
	}

	// Custom signed EdDSA tokens with bad claims/headers.
	signRaw := func(header map[string]any, payload map[string]any) string {
		t.Helper()
		tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims(payload))
		maps.Copy(tok.Header, header)
		signed, err := tok.SignedString(newPriv)
		if err != nil {
			t.Fatal(err)
		}
		return signed
	}
	basePayload := func() map[string]any {
		return map[string]any{
			"iss": Issuer, "aud": AudienceKB, "sub": "alice", "pid": "alpha", "rid": "req-1", "tid": "t1",
			"acl":      map[string]any{"read": map[string]any{"mode": "deny_all"}, "write": map[string]any{"mode": "deny_all"}},
			"caps":     []string{"embed-default"},
			"perm_ver": map[string]any{"consumer": 1, "plan": 1},
			"exp":      now.Add(time.Hour).Unix(),
		}
	}
	mutate := func(fn func(map[string]any)) string {
		p := basePayload()
		fn(p)
		return signRaw(map[string]any{"kid": "k1"}, p)
	}

	cases := []struct {
		name  string
		token string
	}{
		{"empty", ""},
		{"garbage", "not-a-jwt"},
		{"tampered payload", tampered},
		{"expired", expiredToken},
		{"alg none", noneAlgToken},
		{"alg HS256", hsToken},
		{"alg RS256", rsToken},
		{"missing kid", signRaw(map[string]any{}, basePayload())},
		{"wrong typ", signRaw(map[string]any{"kid": "k1", "typ": "at+jwt"}, basePayload())},
		{"wrong iss", mutate(func(p map[string]any) { p["iss"] = "other" })},
		{"wrong aud", mutate(func(p map[string]any) { p["aud"] = "svc:other" })},
		{"multi aud array", mutate(func(p map[string]any) { p["aud"] = []string{AudienceKB, "svc:other"} })},
		{"missing exp", mutate(func(p map[string]any) { delete(p, "exp") })},
		{"missing sub", mutate(func(p map[string]any) { delete(p, "sub") })},
		{"missing pid", mutate(func(p map[string]any) { delete(p, "pid") })},
		{"missing rid", mutate(func(p map[string]any) { delete(p, "rid") })},
		{"missing perm_ver", mutate(func(p map[string]any) { delete(p, "perm_ver") })},
		{"zero plan version", mutate(func(p map[string]any) { p["perm_ver"] = map[string]any{"consumer": 1, "plan": 0} })},
		{"missing caps", mutate(func(p map[string]any) { delete(p, "caps") })},
		{"invalid acl explicit empty", mutate(func(p map[string]any) {
			p["acl"] = map[string]any{"read": map[string]any{"mode": "explicit"}, "write": map[string]any{"mode": "deny_all"}}
		})},
		{"missing acl", mutate(func(p map[string]any) { delete(p, "acl") })},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := verifier.Verify(tc.token); !errors.Is(err, ErrInvalidToken) {
				t.Fatalf("expected ErrInvalidToken for %s, got %v", tc.name, err)
			}
		})
	}
}

func TestACLFromGrants(t *testing.T) {
	// Empty grants must map to deny_all, never unrestricted.
	empty := ACLFromGrants(nil)
	if empty.Read.Mode != ACLDenyAll || empty.Write.Mode != ACLDenyAll {
		t.Fatalf("empty grants: %+v", empty)
	}
	if err := empty.Validate(); err != nil {
		t.Fatal(err)
	}

	// Paired (prefix, tag) grants preserved; write remains deny_all.
	readOnly := ACLFromGrants([]entitlement.Grant{
		{Mode: entitlement.Read, Prefix: new("alpha/"), Tag: new("ops")},
		{Mode: entitlement.Read, Prefix: new("beta/"), Tag: new("eng")},
		{Mode: entitlement.Read, Tag: new("public")},
	})
	if readOnly.Read.Mode != ACLExplicit || len(readOnly.Read.Rules) != 3 || readOnly.Write.Mode != ACLDenyAll {
		t.Fatalf("readOnly: %+v", readOnly)
	}
	if *readOnly.Read.Rules[0].Prefix != "alpha/" || !slices.Equal(readOnly.Read.Rules[0].Tags, []string{"ops"}) ||
		*readOnly.Read.Rules[1].Prefix != "beta/" || !slices.Equal(readOnly.Read.Rules[1].Tags, []string{"eng"}) ||
		readOnly.Read.Rules[2].Prefix != nil || !slices.Equal(readOnly.Read.Rules[2].Tags, []string{"public"}) {
		t.Fatalf("paired rules corrupted: %+v", readOnly.Read.Rules)
	}

	// Write-only grants leave read as deny_all and deduplicate prefixes.
	writeOnly := ACLFromGrants([]entitlement.Grant{
		{Mode: entitlement.Write, Prefix: new("notes/")},
		{Mode: entitlement.Write, Prefix: new("notes/")},
		{Mode: entitlement.Write, Prefix: new("docs/")},
	})
	if writeOnly.Read.Mode != ACLDenyAll || writeOnly.Write.Mode != ACLExplicit ||
		!slices.Equal(writeOnly.Write.Prefixes, []string{"notes/", "docs/"}) {
		t.Fatalf("writeOnly: %+v", writeOnly)
	}

	// Empty prefix without tag maps to unrestricted for that mode.
	unrestricted := ACLFromGrants([]entitlement.Grant{
		{Mode: entitlement.Read, Prefix: new("")},
		{Mode: entitlement.Write, Prefix: new("")},
	})
	if unrestricted.Read.Mode != ACLUnrestricted || unrestricted.Write.Mode != ACLUnrestricted {
		t.Fatalf("unrestricted: %+v", unrestricted)
	}
	if err := unrestricted.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestKeyParsing(t *testing.T) {
	pub, priv := mustKeyPair(t)
	pkcs8, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	privPEM := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}))
	escapedPEM := strings.ReplaceAll(strings.TrimSpace(privPEM), "\n", `\n`)

	pkix, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	pubPEM := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pkix}))

	for _, raw := range []string{
		privPEM,
		escapedPEM,
		base64.StdEncoding.EncodeToString(priv),
		base64.RawURLEncoding.EncodeToString(priv.Seed()),
	} {
		parsed, err := ParsePrivateKey(raw)
		if err != nil || !parsed.Equal(priv) {
			t.Fatalf("failed to parse private key: %v", err)
		}
	}

	for _, raw := range []string{
		pubPEM,
		base64.StdEncoding.EncodeToString(pub),
		base64.RawURLEncoding.EncodeToString(pub),
	} {
		parsed, err := ParsePublicKey(raw)
		if err != nil || !parsed.Equal(pub) {
			t.Fatalf("failed to parse public key: %v", err)
		}
	}

	// Non-Ed25519 keys are rejected without leaking key material.
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	rsaPKCS8, err := x509.MarshalPKCS8PrivateKey(rsaKey)
	if err != nil {
		t.Fatal(err)
	}
	rsaPEM := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: rsaPKCS8}))
	if _, err := ParsePrivateKey(rsaPEM); err == nil || strings.Contains(err.Error(), "BEGIN") {
		t.Fatalf("expected clean rejection for RSA private key, got %v", err)
	}

	rawMap, err := json.Marshal(map[string]string{"k0": pubPEM, "k-old": base64.StdEncoding.EncodeToString(pub)})
	if err != nil {
		t.Fatal(err)
	}
	parsedMap, err := ParsePublicKeyMap(string(rawMap))
	if err != nil || len(parsedMap) != 2 || !parsedMap["k0"].Equal(pub) || !parsedMap["k-old"].Equal(pub) {
		t.Fatalf("ParsePublicKeyMap: %+v, %v", parsedMap, err)
	}
	for _, bad := range []string{"null", "[]", `{"":"abc"}`, `{"k0":"not-a-key"}`, `{}{}`} {
		if _, err := ParsePublicKeyMap(bad); err == nil {
			t.Fatalf("expected ParsePublicKeyMap error for %q", bad)
		}
	}
}
