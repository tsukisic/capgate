package server

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/consumerslots"
	"github.com/tsukisic/gateway/internal/delegation"
	pb "github.com/tsukisic/gateway/internal/gen/knowledge/v1"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/pg/pgtest"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/route"
	"github.com/tsukisic/gateway/internal/tools/kb"
	"github.com/tsukisic/gateway/internal/upstreamslots"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func mustTestEd25519(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return pub, priv
}

func TestDelegationCallbacksAndRevocation(t *testing.T) {
	const adminToken = "admin-secret"
	const serviceToken = "kb-service-secret"

	oldPub, oldPriv := mustTestEd25519(t)
	curPub, curPriv := mustTestEd25519(t)
	_, unknownPriv := mustTestEd25519(t)

	oldSigner, err := delegation.NewSigner("k0", oldPriv)
	if err != nil {
		t.Fatal(err)
	}
	curSigner, err := delegation.NewSigner("k1", curPriv)
	if err != nil {
		t.Fatal(err)
	}
	unknownSigner, err := delegation.NewSigner("k-unknown", unknownPriv)
	if err != nil {
		t.Fatal(err)
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/embeddings":
			_, _ = io.WriteString(w, `{"object":"list","data":[{"embedding":[0.5]}],"usage":{"prompt_tokens":4,"total_tokens":4}}`)
		case "/v1/rerank":
			_, _ = io.WriteString(w, `{"results":[{"index":0,"relevance_score":0.9}],"usage":{"prompt_tokens":3,"total_tokens":3}}`)
		case "/v1/chat/completions":
			_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1}}`)
		case "/v1/responses":
			_, _ = io.WriteString(w, `{"id":"resp_1","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":2,"output_tokens":1}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(upstream.Close)

	db := pgtest.Open(t)
	accounting := ledger.New(db)
	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "up-chat", Protocol: protocol.ProtocolChat, BaseURL: upstream.URL + "/v1", MaxConcurrency: 4},
			{ID: "up-resp", Protocol: protocol.ProtocolResponses, BaseURL: upstream.URL + "/v1", MaxConcurrency: 4},
			{ID: "up-embed", Protocol: protocol.ProtocolEmbedding, BaseURL: upstream.URL + "/v1", MaxConcurrency: 4},
			{ID: "up-rerank", Protocol: protocol.ProtocolRerank, BaseURL: upstream.URL + "/v1", MaxConcurrency: 4},
		},
		Capabilities: []config.Capability{
			{Name: "chat-default", Kind: config.CapabilityChat, Candidates: []config.Candidate{{Upstream: "up-chat", Model: "m"}}},
			{Name: "responses-default", Kind: config.CapabilityChat, Candidates: []config.Candidate{{Upstream: "up-resp", Model: "m"}}},
			{Name: "embed-default", Kind: config.CapabilityEmbedding, Candidates: []config.Candidate{{Upstream: "up-embed", Model: "bge-m3"}}},
			{Name: "rerank-default", Kind: config.CapabilityRerank, Candidates: []config.Candidate{{Upstream: "up-rerank", Model: "bge-rerank"}}},
		},
	}
	cfg.Auth.Mode = config.AuthAPIKey
	cfg.Auth.AdminToken = adminToken
	cfg.Auth.KBServiceToken = serviceToken
	cfg.Auth.Delegation.KeyID = "k1"
	cfg.Auth.Delegation.PrivateKey = curPriv
	cfg.Auth.Delegation.OldPublicKeys = map[string]ed25519.PublicKey{"k0": oldPub}

	log := slog.New(slog.DiscardHandler)
	router := New(log, nil)
	RegisterRoutes(router, cfg, db, nil, accounting, log)

	doReq := func(method, path, auth string, headers map[string]string, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if auth != "" {
			req.Header.Set("Authorization", "Bearer "+auth)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		return serveKB(t, router, req, want)
	}
	manage := func(method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		return doReq(method, "/admin"+path, adminToken, nil, body, want)
	}

	manage("POST", "/projects", `{"id":"alpha","name":"Alpha"}`, 201)
	manage("POST", "/plans", `{"id":"plan-a","project_id":"alpha","name":"Full","capabilities":{"chat-default":{},"responses-default":{},"embed-default":{},"rerank-default":{},"search_knowledge":{}},"max_concurrency":2,"enforce_balance":false}`, 201)
	manage("POST", "/consumers", `{"id":"alice","name":"Alice","project_id":"alpha","plan_id":"plan-a","kind":"end_user"}`, 201)
	keyResp := decodeTenantResponse[struct{ Key, ID string }](t, manage("POST", "/consumers/alice/keys", "", 201))

	// Seed a parent request owned by alpha/alice.
	const parentID = "parent-req-1"
	if err := accounting.StartTool(t.Context(), call.Call{
		ID: parentID, ToolCallID: "tc-1", Capability: "search_knowledge", StartedAt: time.Now(),
	}, identity.Principal{ProjectID: "alpha", ConsumerID: "alice", CallerID: "alice"}, "mcp", "trace-from-parent"); err != nil {
		t.Fatal(err)
	}

	currentVersions := func() delegation.PermVersion {
		t.Helper()
		var cv, pv int64
		if err := db.Raw(`SELECT c.version, p.version FROM gw.consumers c JOIN gw.plans p ON p.id = c.plan_id WHERE c.id = 'alice'`).Row().Scan(&cv, &pv); err != nil {
			t.Fatal(err)
		}
		return delegation.PermVersion{Consumer: cv, Plan: pv}
	}
	mint := func(signer *delegation.Signer, caps []string, ttl time.Duration) string {
		t.Helper()
		tok, err := signer.Sign(delegation.IssueParams{
			ConsumerID:  "alice",
			ProjectID:   "alpha",
			RequestID:   parentID,
			TraceID:     "trace-from-token",
			ACL:         delegation.ACL{Read: delegation.ReadACL{Mode: delegation.ACLDenyAll}, Write: delegation.WriteACL{Mode: delegation.ACLDenyAll}},
			Caps:        caps,
			PermVersion: currentVersions(),
			ExpiresAt:   time.Now().Add(ttl),
		})
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}

	const embedBody = `{"model":"embed-default","input":"hi"}`
	const rerankBody = `{"model":"rerank-default","query":"q","documents":["a","b"]}`
	const chatBody = `{"model":"chat-default","messages":[{"role":"user","content":"hi"}]}`
	const respBody = `{"model":"responses-default","input":"hi"}`

	assertCode := func(w *httptest.ResponseRecorder, wantCode string) {
		t.Helper()
		resp := decodeTenantResponse[struct{ Error struct{ Code string } }](t, w)
		if resp.Error.Code != wantCode {
			t.Fatalf("error code = %q, want %q (%s)", resp.Error.Code, wantCode, w.Body)
		}
	}

	// 1. Valid search delegation: BOTH embed-default AND rerank-default succeed even though
	// built-in svc:kb plan in DB only lists embed-default.
	searchTok := mint(curSigner, delegation.CapsForSearch(), time.Minute)
	wEmbed := doReq("POST", "/v1/embeddings", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: searchTok}, embedBody, 200)
	childEmbed, _, _, err := accounting.Request(t.Context(), wEmbed.Header().Get("X-Request-Id"))
	if err != nil || childEmbed.ProjectID != "alpha" || childEmbed.ConsumerID != "alice" ||
		childEmbed.CallerID != identity.KBCallerID || childEmbed.ParentRequestID == nil || *childEmbed.ParentRequestID != parentID ||
		childEmbed.TraceID == nil || *childEmbed.TraceID != "trace-from-token" {
		t.Fatalf("delegated embedding ledger row: %+v, err=%v", childEmbed, err)
	}
	wRerank := doReq("POST", "/v1/rerank", serviceToken, map[string]string{
		delegation.HeaderOnBehalfOf: searchTok,
		"X-Trace-Id":                "explicit-callback-trace",
	}, rerankBody, 200)
	childRerank, _, _, err := accounting.Request(t.Context(), wRerank.Header().Get("X-Request-Id"))
	if err != nil || childRerank.ConsumerID != "alice" || childRerank.CallerID != identity.KBCallerID ||
		childRerank.TraceID == nil || *childRerank.TraceID != "explicit-callback-trace" {
		t.Fatalf("delegated rerank ledger row: %+v, err=%v", childRerank, err)
	}

	// 2. Rotation: token signed by old key k0 succeeds; unknown kid fails 401.
	oldTok := mint(oldSigner, delegation.CapsForSearch(), time.Minute)
	doReq("POST", "/v1/embeddings", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: oldTok}, embedBody, 200)
	unknownTok := mint(unknownSigner, delegation.CapsForSearch(), time.Minute)
	assertCode(doReq("POST", "/v1/embeddings", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: unknownTok}, embedBody, 401), "invalid_delegation")

	// 3. Invalid delegation cases all return 401 invalid_delegation.
	parts := strings.Split(searchTok, ".")
	tampered := parts[0] + "." + base64.RawURLEncoding.EncodeToString([]byte(`{"iss":"gw","aud":"svc:kb","sub":"alice","pid":"alpha","rid":"parent-req-1","tid":"x","acl":{"read":{"mode":"deny_all"},"write":{"mode":"deny_all"}},"caps":["chat-default"],"perm_ver":{"consumer":1,"plan":1},"exp":4000000000}`)) + "." + parts[2]
	noneAlg := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT","kid":"k1"}`)) + "." + parts[1] + "."
	hs := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"iss": delegation.Issuer, "aud": delegation.AudienceKB, "sub": "alice", "pid": "alpha", "rid": parentID,
		"acl":      map[string]any{"read": map[string]any{"mode": "deny_all"}, "write": map[string]any{"mode": "deny_all"}},
		"caps":     []string{"embed-default"},
		"perm_ver": map[string]any{"consumer": 1, "plan": 1},
		"exp":      time.Now().Add(time.Minute).Unix(),
	})
	hs.Header["kid"] = "k1"
	hsTok, err := hs.SignedString([]byte(curPub))
	if err != nil {
		t.Fatal(err)
	}

	expiredTok := mint(curSigner, delegation.CapsForSearch(), -time.Second)
	wrongParentTok, _ := curSigner.Sign(delegation.IssueParams{
		ConsumerID: "alice", ProjectID: "alpha", RequestID: "missing-parent",
		ACL: delegation.ACL{Read: delegation.ReadACL{Mode: delegation.ACLDenyAll}, Write: delegation.WriteACL{Mode: delegation.ACLDenyAll}},
		Caps: delegation.CapsForSearch(), PermVersion: currentVersions(), ExpiresAt: time.Now().Add(time.Minute),
	})
	wrongOwnerTok, _ := curSigner.Sign(delegation.IssueParams{
		ConsumerID: "other", ProjectID: "alpha", RequestID: parentID,
		ACL: delegation.ACL{Read: delegation.ReadACL{Mode: delegation.ACLDenyAll}, Write: delegation.WriteACL{Mode: delegation.ACLDenyAll}},
		Caps: delegation.CapsForSearch(), PermVersion: currentVersions(), ExpiresAt: time.Now().Add(time.Minute),
	})
	badIssTok := func() string {
		tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{
			"iss": "not-gw", "aud": delegation.AudienceKB, "sub": "alice", "pid": "alpha", "rid": parentID,
			"acl":      map[string]any{"read": map[string]any{"mode": "deny_all"}, "write": map[string]any{"mode": "deny_all"}},
			"caps":     []string{"embed-default"},
			"perm_ver": map[string]any{"consumer": 1, "plan": 1},
			"exp":      time.Now().Add(time.Minute).Unix(),
		})
		tok.Header["kid"] = "k1"
		s, _ := tok.SignedString(curPriv)
		return s
	}()
	badAudTok := func() string {
		tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{
			"iss": delegation.Issuer, "aud": "svc:other", "sub": "alice", "pid": "alpha", "rid": parentID,
			"acl":      map[string]any{"read": map[string]any{"mode": "deny_all"}, "write": map[string]any{"mode": "deny_all"}},
			"caps":     []string{"embed-default"},
			"perm_ver": map[string]any{"consumer": 1, "plan": 1},
			"exp":      time.Now().Add(time.Minute).Unix(),
		})
		tok.Header["kid"] = "k1"
		s, _ := tok.SignedString(curPriv)
		return s
	}()

	for _, tc := range []struct {
		name    string
		auth    string
		headers map[string]string
	}{
		{"parent id without token", serviceToken, map[string]string{"X-Parent-Request-Id": parentID}},
		{"missing token", serviceToken, nil},
		{"forged garbage", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: "forged.token.value"}},
		{"tampered", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: tampered}},
		{"expired", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: expiredTok}},
		{"alg none", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: noneAlg}},
		{"alg HS256", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: hsTok}},
		{"wrong iss", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: badIssTok}},
		{"wrong aud", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: badAudTok}},
		{"missing parent row", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: wrongParentTok}},
		{"mismatched parent owner", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: wrongOwnerTok}},
		{"mismatched X-Parent-Request-Id header", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: searchTok, "X-Parent-Request-Id": "other"}},
		{"non-service caller with X-On-Behalf-Of", keyResp.Key, map[string]string{delegation.HeaderOnBehalfOf: searchTok}},
	} {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			assertCode(doReq("POST", "/v1/embeddings", tc.auth, tc.headers, embedBody, 401), "invalid_delegation")
		})
	}

	// 4. Capability intersection: token.caps ∩ sub plan -> out-of-scope returns 403 forbidden.
	assertCode(doReq("POST", "/v1/chat/completions", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: searchTok}, chatBody, 403), "forbidden")
	assertCode(doReq("POST", "/v1/responses", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: searchTok}, respBody, 403), "forbidden")
	ingestTok := mint(curSigner, delegation.CapsForIngest(), delegation.IngestTTL)
	assertCode(doReq("POST", "/v1/rerank", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: ingestTok}, rerankBody, 403), "forbidden")
	emptyCapsTok := mint(curSigner, delegation.CapsNone(), time.Minute)
	assertCode(doReq("POST", "/v1/embeddings", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: emptyCapsTok}, embedBody, 403), "forbidden")

	// 5. Real-time revocation: unexpired 24h ingest token is immediately blocked after every mutation.
	doReq("POST", "/v1/embeddings", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: ingestTok}, embedBody, 200)

	// 5a. AddGrant bumps consumer.version -> old 24h token rejected.
	grantResp := decodeTenantResponse[struct{ ID int64 }](t, manage("POST", "/consumers/alice/grants", `{"mode":"read","prefix":"alpha/"}`, 201))
	assertCode(doReq("POST", "/v1/embeddings", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: ingestTok}, embedBody, 401), "invalid_delegation")

	// Fresh 24h token works, then DeleteGrant bumps consumer.version -> rejected.
	ingestTok = mint(curSigner, delegation.CapsForIngest(), delegation.IngestTTL)
	doReq("POST", "/v1/embeddings", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: ingestTok}, embedBody, 200)
	manage("DELETE", fmt.Sprintf("/grants/%d", grantResp.ID), "", 204)
	assertCode(doReq("POST", "/v1/embeddings", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: ingestTok}, embedBody, 401), "invalid_delegation")

	// 5b. RevokeKey bumps consumer.version -> rejected.
	ingestTok = mint(curSigner, delegation.CapsForIngest(), delegation.IngestTTL)
	doReq("POST", "/v1/embeddings", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: ingestTok}, embedBody, 200)
	manage("DELETE", "/keys/"+keyResp.ID, "", 204)
	assertCode(doReq("POST", "/v1/embeddings", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: ingestTok}, embedBody, 401), "invalid_delegation")

	// 5c. UpdatePlan bumps plan.version -> rejected; also verify plan missing rerank returns 403.
	ingestTok = mint(curSigner, delegation.CapsForIngest(), delegation.IngestTTL)
	doReq("POST", "/v1/embeddings", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: ingestTok}, embedBody, 200)
	manage("PUT", "/plans/plan-a", `{"name":"EmbedOnly","capabilities":{"embed-default":{}},"max_concurrency":2,"enforce_balance":false}`, 204)
	assertCode(doReq("POST", "/v1/embeddings", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: ingestTok}, embedBody, 401), "invalid_delegation")

	searchTokNoRerank := mint(curSigner, delegation.CapsForSearch(), time.Minute)
	doReq("POST", "/v1/embeddings", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: searchTokNoRerank}, embedBody, 200)
	assertCode(doReq("POST", "/v1/rerank", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: searchTokNoRerank}, rerankBody, 403), "forbidden")

	// 5d. DisableConsumer immediately blocks unexpired 24h token.
	ingestTok = mint(curSigner, delegation.CapsForIngest(), delegation.IngestTTL)
	doReq("POST", "/v1/embeddings", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: ingestTok}, embedBody, 200)
	manage("POST", "/consumers/alice/disable", "", 204)
	assertCode(doReq("POST", "/v1/embeddings", serviceToken, map[string]string{delegation.HeaderOnBehalfOf: ingestTok}, embedBody, 401), "invalid_delegation")
}

func TestConsumerSlotsNoDeadlock(t *testing.T) {
	const adminToken = "admin-secret"
	const serviceToken = "kb-service-secret"
	_, priv := mustTestEd25519(t)
	signer, err := delegation.NewSigner("k1", priv)
	if err != nil {
		t.Fatal(err)
	}

	chatStarted := make(chan struct{}, 1)
	releaseChat := make(chan struct{})
	embedStarted := make(chan struct{}, 2)
	releaseEmbed := make(chan struct{})
	var blockEmbed sync.Mutex
	shouldBlockEmbed := false

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/chat/completions":
			select {
			case chatStarted <- struct{}{}:
			default:
			}
			<-releaseChat
			_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"done"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
		case "/v1/embeddings":
			blockEmbed.Lock()
			blocking := shouldBlockEmbed
			blockEmbed.Unlock()
			if blocking {
				embedStarted <- struct{}{}
				<-releaseEmbed
			}
			_, _ = io.WriteString(w, `{"object":"list","data":[{"embedding":[0.1]}],"usage":{"prompt_tokens":2,"total_tokens":2}}`)
		case "/v1/rerank":
			_, _ = io.WriteString(w, `{"results":[{"index":0,"relevance_score":0.8}],"usage":{"prompt_tokens":2,"total_tokens":2}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(upstream.Close)

	db := pgtest.Open(t)
	accounting := ledger.New(db)
	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "up-chat", Protocol: protocol.ProtocolChat, BaseURL: upstream.URL + "/v1", MaxConcurrency: 4},
			{ID: "up-embed", Protocol: protocol.ProtocolEmbedding, BaseURL: upstream.URL + "/v1", MaxConcurrency: 4},
			{ID: "up-rerank", Protocol: protocol.ProtocolRerank, BaseURL: upstream.URL + "/v1", MaxConcurrency: 4},
		},
		Capabilities: []config.Capability{
			{Name: "chat-default", Kind: config.CapabilityChat, Candidates: []config.Candidate{{Upstream: "up-chat", Model: "m"}}},
			{Name: "embed-default", Kind: config.CapabilityEmbedding, Candidates: []config.Candidate{{Upstream: "up-embed", Model: "bge-m3"}}},
			{Name: "rerank-default", Kind: config.CapabilityRerank, Candidates: []config.Candidate{{Upstream: "up-rerank", Model: "bge-rerank"}}},
		},
	}
	cfg.Auth.Mode = config.AuthAPIKey
	cfg.Auth.AdminToken = adminToken
	cfg.Auth.KBServiceToken = serviceToken
	cfg.Auth.Delegation.KeyID = "k1"
	cfg.Auth.Delegation.PrivateKey = priv

	log := slog.New(slog.DiscardHandler)
	router := New(log, nil)
	RegisterRoutes(router, cfg, db, nil, accounting, log)

	manage := func(method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, "/admin"+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")
		return serveKB(t, router, req, want)
	}
	manage("POST", "/projects", `{"id":"alpha","name":"Alpha"}`, 201)
	manage("POST", "/plans", `{"id":"plan-one","project_id":"alpha","name":"SingleSlot","capabilities":{"chat-default":{},"embed-default":{},"rerank-default":{},"search_knowledge":{}},"max_concurrency":1,"enforce_balance":false}`, 201)
	manage("POST", "/consumers", `{"id":"alice","name":"Alice","project_id":"alpha","plan_id":"plan-one","kind":"end_user"}`, 201)
	aliceKey := decodeTenantResponse[struct{ Key string }](t, manage("POST", "/consumers/alice/keys", "", 201)).Key

	const parentID = "parent-slot-1"
	if err := accounting.StartTool(t.Context(), call.Call{
		ID: parentID, ToolCallID: "tc-slot", Capability: "search_knowledge", StartedAt: time.Now(),
	}, identity.Principal{ProjectID: "alpha", ConsumerID: "alice", CallerID: "alice"}, "mcp", "slot-trace"); err != nil {
		t.Fatal(err)
	}
	token, err := signer.Sign(delegation.IssueParams{
		ConsumerID: "alice", ProjectID: "alpha", RequestID: parentID, TraceID: "slot-trace",
		ACL:         delegation.ACL{Read: delegation.ReadACL{Mode: delegation.ACLDenyAll}, Write: delegation.WriteACL{Mode: delegation.ACLDenyAll}},
		Caps:        delegation.CapsForSearch(),
		PermVersion: delegation.PermVersion{Consumer: 1, Plan: 1},
		ExpiresAt:   time.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}

	// Start alice's first direct request occupying her only slot (max_concurrency=1).
	firstDone := make(chan int, 1)
	go func() {
		req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"chat-default","messages":[{"role":"user","content":"hold"}]}`))
		req.Header.Set("Authorization", "Bearer "+aliceKey)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		firstDone <- w.Code
	}()
	select {
	case <-chatStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("first request did not reach upstream")
	}

	// Second concurrent direct request from alice must fail immediately with 429 consumer_concurrency.
	secondReq := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"chat-default","messages":[{"role":"user","content":"second"}]}`))
	secondReq.Header.Set("Authorization", "Bearer "+aliceKey)
	secondResp := serveKB(t, router, secondReq, http.StatusTooManyRequests)
	if !strings.Contains(secondResp.Body.String(), `"code":"consumer_concurrency"`) {
		t.Fatalf("expected consumer_concurrency, got %s", secondResp.Body)
	}

	// Delegated callbacks for alice (/v1/embeddings and /v1/rerank) must NOT deadlock because they use svc:kb slot.
	for _, cb := range []struct{ path, body string }{
		{"/v1/embeddings", `{"model":"embed-default","input":"hi"}`},
		{"/v1/rerank", `{"model":"rerank-default","query":"q","documents":["doc1"]}`},
	} {
		req := httptest.NewRequest("POST", cb.path, strings.NewReader(cb.body))
		req.Header.Set("Authorization", "Bearer "+serviceToken)
		req.Header.Set(delegation.HeaderOnBehalfOf, token)
		w := serveKB(t, router, req, http.StatusOK)
		row, _, _, err := accounting.Request(t.Context(), w.Header().Get("X-Request-Id"))
		if err != nil || row.ConsumerID != "alice" || row.CallerID != identity.KBCallerID ||
			row.ParentRequestID == nil || *row.ParentRequestID != parentID {
			t.Fatalf("delegated callback %s attribution: %+v, err=%v", cb.path, row, err)
		}
	}

	// Verify svc:kb service slot honors svc:kb plan max_concurrency (default 1 -> 429 on 2nd; updated to 2 -> succeeds).
	blockEmbed.Lock()
	shouldBlockEmbed = true
	blockEmbed.Unlock()
	cbDone := make(chan int, 1)
	go func() {
		req := httptest.NewRequest("POST", "/v1/embeddings", strings.NewReader(`{"model":"embed-default","input":"hold-svc"}`))
		req.Header.Set("Authorization", "Bearer "+serviceToken)
		req.Header.Set(delegation.HeaderOnBehalfOf, token)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		cbDone <- w.Code
	}()
	select {
	case <-embedStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("first service callback did not reach upstream")
	}
	secondCB := httptest.NewRequest("POST", "/v1/rerank", strings.NewReader(`{"model":"rerank-default","query":"q","documents":["a"]}`))
	secondCB.Header.Set("Authorization", "Bearer "+serviceToken)
	secondCB.Header.Set(delegation.HeaderOnBehalfOf, token)
	secondCBResp := serveKB(t, router, secondCB, http.StatusTooManyRequests)
	if !strings.Contains(secondCBResp.Body.String(), `"code":"consumer_concurrency"`) {
		t.Fatalf("expected svc:kb consumer_concurrency, got %s", secondCBResp.Body)
	}
	// Raise svc:kb max_concurrency to 2 via admin API; second callback now succeeds immediately.
	manage("PUT", "/plans/svc:kb", `{"name":"svc:kb","capabilities":{"embed-default":{}},"max_concurrency":2,"enforce_balance":false}`, 204)
	thirdCB := httptest.NewRequest("POST", "/v1/rerank", strings.NewReader(`{"model":"rerank-default","query":"q","documents":["a"]}`))
	thirdCB.Header.Set("Authorization", "Bearer "+serviceToken)
	thirdCB.Header.Set(delegation.HeaderOnBehalfOf, token)
	serveKB(t, router, thirdCB, http.StatusOK)

	close(releaseEmbed)
	if code := <-cbDone; code != http.StatusOK {
		t.Fatalf("first service callback status = %d", code)
	}

	// Release alice's first request; her slot frees and a subsequent direct request succeeds.
	close(releaseChat)
	if code := <-firstDone; code != http.StatusOK {
		t.Fatalf("first direct request status = %d", code)
	}
	afterReq := httptest.NewRequest("POST", "/v1/embeddings", strings.NewReader(`{"model":"embed-default","input":"after"}`))
	afterReq.Header.Set("Authorization", "Bearer "+aliceKey)
	blockEmbed.Lock()
	shouldBlockEmbed = false
	blockEmbed.Unlock()
	serveKB(t, router, afterReq, http.StatusOK)
}

type recordedDelegationRPC struct {
	method string
	claims delegation.Claims
	now    time.Time
}

type delegationCaptureKB struct {
	pb.UnimplementedKnowledgeServer
	verifier *delegation.Verifier
	mu       sync.Mutex
	calls    []recordedDelegationRPC
}

func (s *delegationCaptureKB) capture(ctx context.Context, method string) error {
	tokens := metadata.ValueFromIncomingContext(ctx, delegation.MetadataKey)
	if len(tokens) != 1 {
		return errors.New("missing x-delegation metadata")
	}
	claims, err := s.verifier.Verify(tokens[0])
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.calls = append(s.calls, recordedDelegationRPC{method: method, claims: claims, now: time.Now()})
	s.mu.Unlock()
	return nil
}

func (s *delegationCaptureKB) Search(ctx context.Context, _ *pb.SearchRequest) (*pb.SearchResponse, error) {
	if err := s.capture(ctx, "Search"); err != nil {
		return nil, err
	}
	return &pb.SearchResponse{}, nil
}

func (s *delegationCaptureKB) Grep(ctx context.Context, _ *pb.GrepRequest) (*pb.GrepResponse, error) {
	if err := s.capture(ctx, "Grep"); err != nil {
		return nil, err
	}
	return &pb.GrepResponse{}, nil
}

func (s *delegationCaptureKB) Read(ctx context.Context, _ *pb.ReadRequest) (*pb.ReadResponse, error) {
	if err := s.capture(ctx, "Read"); err != nil {
		return nil, err
	}
	return &pb.ReadResponse{VersionSeq: 1}, nil
}

func (s *delegationCaptureKB) List(ctx context.Context, _ *pb.ListRequest) (*pb.ListResponse, error) {
	if err := s.capture(ctx, "List"); err != nil {
		return nil, err
	}
	return &pb.ListResponse{}, nil
}

func (s *delegationCaptureKB) GetJob(ctx context.Context, req *pb.GetJobRequest) (*pb.GetJobResponse, error) {
	if err := s.capture(ctx, "GetJob"); err != nil {
		return nil, err
	}
	return &pb.GetJobResponse{JobId: req.JobId, State: pb.JobState_JOB_STATE_DONE}, nil
}

func (s *delegationCaptureKB) UpdateTags(ctx context.Context, _ *pb.UpdateTagsRequest) (*pb.UpdateTagsResponse, error) {
	if err := s.capture(ctx, "UpdateTags"); err != nil {
		return nil, err
	}
	return &pb.UpdateTagsResponse{}, nil
}

func (s *delegationCaptureKB) DeleteDocument(ctx context.Context, _ *pb.DeleteDocumentRequest) (*pb.DeleteDocumentResponse, error) {
	if err := s.capture(ctx, "DeleteDocument"); err != nil {
		return nil, err
	}
	return &pb.DeleteDocumentResponse{}, nil
}

func (s *delegationCaptureKB) CreateDocument(stream pb.Knowledge_CreateDocumentServer) error {
	if err := s.capture(stream.Context(), "CreateDocument"); err != nil {
		return err
	}
	for {
		_, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	return stream.SendAndClose(&pb.CreateDocumentResponse{JobId: testKBJob})
}

func TestKBAndMCPDelegationInjectionAndSlots(t *testing.T) {
	pub, priv := mustTestEd25519(t)
	signer, err := delegation.NewSigner("k1", priv)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := delegation.NewVerifier("k1", pub, nil)
	if err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	capture := &delegationCaptureKB{verifier: verifier}
	rpc := grpc.NewServer()
	pb.RegisterKnowledgeServer(rpc, capture)
	go func() { _ = rpc.Serve(listener) }()
	t.Cleanup(rpc.Stop)
	client, err := kb.New(listener.Addr().String(), "internal-only", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	db := pgtest.Open(t)
	accounting := ledger.New(db)
	log := slog.New(slog.DiscardHandler)
	slots := consumerslots.New()

	// Seed a tenant with paired read grants and one write grant.
	db.Exec(`INSERT INTO gw.projects (id, name) VALUES ('alpha', 'Alpha')`)
	db.Exec(`INSERT INTO gw.plans (id, project_id, name, capabilities, max_concurrency, enforce_balance)
		VALUES ('plan-kb', 'alpha', 'KB', '{"search_knowledge":{},"grep_knowledge":{},"read_document":{},"list_knowledge":{},"save_knowledge":{}}'::jsonb, 1, false)`)
	db.Exec(`INSERT INTO gw.consumers (id, project_id, plan_id, kind, name, version)
		VALUES ('alice', 'alpha', 'plan-kb', 'end_user', 'Alice', 3)`)
	db.Exec(`INSERT INTO gw.kb_grants (project_id, consumer_id, mode, prefix, tag) VALUES
		('alpha', 'alice', 'read', 'docs/', 'ops'),
		('alpha', 'alice', 'read', 'runbooks/', 'sre'),
		('alpha', 'alice', 'write', 'notes/', NULL)`)

	principal := identity.Principal{
		ProjectID: "alpha", ConsumerID: "alice", CallerID: "alice",
		Kind: identity.KindEndUser, PlanID: "plan-kb", ConsumerVersion: 3, PlanVersion: 1,
	}
	staticResolver := identity.Resolver(resolverFunc(func(*http.Request) (identity.Principal, bool) {
		return principal, true
	}))

	router := New(log, nil)
	load := loadEntitlement(db, log)
	// Mount unguarded test routes directly to verify the signing/injection/slot paths while
	// production RegisterRoutes retains blockTenantKB / tenantKBRestriction until #62.
	registerMCP(router.Group("/mcp", Authenticate(staticResolver), load), client, accounting, log, signer, slots, false)
	registerKB(router.Group("/api/kb", Authenticate(staticResolver), load), client, accounting, log, signer, slots)

	const validTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	const wantTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"

	callMCP := func(name, args string) {
		t.Helper()
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":%q,"arguments":%s}}`, name, args)
		req := mcpPost(t.Context(), "/mcp", "2025-11-25", body)
		req.Header.Set("traceparent", validTraceparent)
		w := serveKB(t, router, req, http.StatusOK)
		if strings.Contains(w.Body.String(), `"isError":true`) {
			t.Fatalf("mcp %s failed: %s", name, w.Body)
		}
	}
	callMCP("search_knowledge", `{"query":"q"}`)
	callMCP("grep_knowledge", `{"pattern":"p"}`)
	callMCP("read_document", `{"uri":"kb://docs/a.md"}`)
	callMCP("list_knowledge", `{}`)
	callMCP("save_knowledge", `{"path":"notes/a.md","content":"hello"}`)

	// Also exercise /api/kb/* unary + streaming upload.
	kbReq := func(method, path, body string, want int) {
		t.Helper()
		req := httptest.NewRequest(method, "/api/kb"+path, strings.NewReader(body))
		req.Header.Set("traceparent", validTraceparent)
		serveKB(t, router, req, want)
	}
	kbReq("GET", "/documents", "", http.StatusOK)
	kbReq("GET", "/jobs/"+testKBJob, "", http.StatusOK)
	kbReq("GET", "/documents/docs/a.md", "", http.StatusOK)
	kbReq("PATCH", "/documents/notes/a.md", `{"tags":["t"]}`, http.StatusNoContent)
	kbReq("DELETE", "/documents/notes/a.md", "", http.StatusNoContent)
	uploadReq := kbMultipart(t, "notes/upload.md", "body")
	uploadReq.Header.Set("traceparent", validTraceparent)
	uploadW := serveKB(t, router, uploadReq, http.StatusAccepted)
	uploadRow, _, _, err := accounting.Request(t.Context(), uploadW.Header().Get("X-Request-Id"))
	if err != nil || uploadRow.TraceID == nil || *uploadRow.TraceID != wantTraceID {
		t.Fatalf("upload trace_id: %+v, %v", uploadRow, err)
	}

	// Verify captured delegation claims across all 11 RPCs.
	if len(capture.calls) != 11 {
		t.Fatalf("captured %d RPCs, want 11", len(capture.calls))
	}
	for _, rec := range capture.calls {
		c := rec.claims
		if c.Subject != "alice" || c.ProjectID != "alpha" || c.RequestID == "" ||
			c.TraceID != wantTraceID || c.PermVersion != (delegation.PermVersion{Consumer: 3, Plan: 1}) {
			t.Fatalf("%s claims metadata mismatch: %+v", rec.method, c)
		}
		if c.ACL.Read.Mode != delegation.ACLExplicit || len(c.ACL.Read.Rules) != 2 ||
			*c.ACL.Read.Rules[0].Prefix != "docs/" || !slices.Equal(c.ACL.Read.Rules[0].Tags, []string{"ops"}) ||
			*c.ACL.Read.Rules[1].Prefix != "runbooks/" || !slices.Equal(c.ACL.Read.Rules[1].Tags, []string{"sre"}) ||
			c.ACL.Write.Mode != delegation.ACLExplicit || !slices.Equal(c.ACL.Write.Prefixes, []string{"notes/"}) {
			t.Fatalf("%s ACL mismatch: %+v", rec.method, c.ACL)
		}
		ttl := c.ExpiresAt.Sub(rec.now)
		switch rec.method {
		case "Search":
			if !slices.Equal(c.Caps, []string{delegation.CapEmbedDefault, delegation.CapRerankDefault}) {
				t.Fatalf("Search caps = %v", c.Caps)
			}
			// client timeout (2s) + 5s grace = ~7s.
			if ttl < 4*time.Second || ttl > 12*time.Second {
				t.Fatalf("Search exp TTL = %v, want ~7s", ttl)
			}
		case "CreateDocument":
			if !slices.Equal(c.Caps, []string{delegation.CapEmbedDefault}) {
				t.Fatalf("CreateDocument caps = %v", c.Caps)
			}
			if ttl < 23*time.Hour || ttl > 25*time.Hour {
				t.Fatalf("CreateDocument exp TTL = %v, want ~24h", ttl)
			}
		default:
			if len(c.Caps) != 0 {
				t.Fatalf("%s caps = %v, want []", rec.method, c.Caps)
			}
			if ttl < 4*time.Second || ttl > 12*time.Second {
				t.Fatalf("%s exp TTL = %v, want ~7s", rec.method, ttl)
			}
		}
	}

	// Verify /mcp and /api/kb reject with rate-limit when alice's slot is occupied.
	release, ok := slots.TryAcquire(t.Context(), "alice", 1)
	if !ok {
		t.Fatal("acquire alice slot")
	}
	defer release()
	kbReq("GET", "/documents", "", http.StatusTooManyRequests)
	busyMCP := mcpPost(t.Context(), "/mcp", "2025-11-25", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search_knowledge","arguments":{"query":"q"}}}`)
	busyW := serveKB(t, router, busyMCP, http.StatusOK)
	if !strings.Contains(busyW.Body.String(), "consumer_concurrency") {
		t.Fatalf("expected MCP consumer_concurrency rejection, got %s", busyW.Body)
	}
}

type callbackKBServer struct {
	pb.UnimplementedKnowledgeServer
	onSearch func(ctx context.Context, token string) error
}

func (s *callbackKBServer) Search(ctx context.Context, _ *pb.SearchRequest) (*pb.SearchResponse, error) {
	tokens := metadata.ValueFromIncomingContext(ctx, delegation.MetadataKey)
	if len(tokens) != 1 {
		return nil, errors.New("missing x-delegation metadata")
	}
	if err := s.onSearch(ctx, tokens[0]); err != nil {
		return nil, err
	}
	return &pb.SearchResponse{}, nil
}

func TestMCPSearchDelegationRoundTripNoDeadlock(t *testing.T) {
	const serviceToken = "kb-service-secret"
	pub, priv := mustTestEd25519(t)
	signer, err := delegation.NewSigner("k1", priv)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := delegation.NewVerifier("k1", pub, nil)
	if err != nil {
		t.Fatal(err)
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/embeddings":
			_, _ = io.WriteString(w, `{"object":"list","data":[{"embedding":[0.25]}],"usage":{"prompt_tokens":3,"total_tokens":3}}`)
		case "/v1/rerank":
			_, _ = io.WriteString(w, `{"results":[{"index":0,"relevance_score":0.95}],"usage":{"prompt_tokens":2,"total_tokens":2}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(upstream.Close)

	db := pgtest.Open(t)
	accounting := ledger.New(db)
	log := slog.New(slog.DiscardHandler)
	slots := consumerslots.New()

	db.Exec(`INSERT INTO gw.projects (id, name) VALUES ('alpha', 'Alpha')`)
	db.Exec(`INSERT INTO gw.plans (id, project_id, name, capabilities, max_concurrency, enforce_balance)
		VALUES ('plan-rt', 'alpha', 'RT', '{"embed-default":{},"rerank-default":{},"search_knowledge":{}}'::jsonb, 1, false)`)
	db.Exec(`INSERT INTO gw.consumers (id, project_id, plan_id, kind, name, version)
		VALUES ('alice', 'alpha', 'plan-rt', 'end_user', 'Alice', 1)`)
	db.Exec(`INSERT INTO gw.kb_grants (project_id, consumer_id, mode, prefix, tag)
		VALUES ('alpha', 'alice', 'read', 'docs/', NULL)`)

	principal := identity.Principal{
		ProjectID: "alpha", ConsumerID: "alice", CallerID: "alice",
		Kind: identity.KindEndUser, PlanID: "plan-rt", ConsumerVersion: 1, PlanVersion: 1,
	}
	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "up-embed", Protocol: protocol.ProtocolEmbedding, BaseURL: upstream.URL + "/v1", MaxConcurrency: 2},
			{ID: "up-rerank", Protocol: protocol.ProtocolRerank, BaseURL: upstream.URL + "/v1", MaxConcurrency: 2},
		},
		Capabilities: []config.Capability{
			{Name: "embed-default", Kind: config.CapabilityEmbedding, Candidates: []config.Candidate{{Upstream: "up-embed", Model: "bge-m3"}}},
			{Name: "rerank-default", Kind: config.CapabilityRerank, Candidates: []config.Candidate{{Upstream: "up-rerank", Model: "bge-rerank"}}},
		},
	}

	router := New(log, nil)
	v1Resolver := resolverFunc(func(r *http.Request) (identity.Principal, bool) {
		if identity.MatchesBearer(r, serviceToken) {
			return identity.Principal{CallerID: identity.KBCallerID, Kind: identity.KindService}, true
		}
		if identity.MatchesBearer(r, "alice-key") {
			return principal, true
		}
		return identity.Principal{}, false
	})
	load := loadEntitlement(db, log)
	v1Routes := router.Group("/v1", Authenticate(v1Resolver), verifyServiceDelegation(verifier, db, accounting, log), load)
	NewV1(log, route.New(cfg), proxy.New(upstreamslots.New(cfg.Upstreams)), accounting).WithConsumerSlots(slots).Register(v1Routes)

	var callbackEmbedID, callbackRerankID string
	var directStatus int
	kbSrv := &callbackKBServer{
		onSearch: func(_ context.Context, token string) error {
			// While alice's MCP search_knowledge holds her sole slot (max_concurrency=1),
			// a concurrent direct request from alice must be rejected with 429 consumer_concurrency.
			directReq := httptest.NewRequest("POST", "/v1/embeddings", strings.NewReader(`{"model":"embed-default","input":"direct"}`))
			directReq.Header.Set("Authorization", "Bearer alice-key")
			directW := httptest.NewRecorder()
			router.ServeHTTP(directW, directReq)
			directStatus = directW.Code
			if directW.Code != http.StatusTooManyRequests || !strings.Contains(directW.Body.String(), `"code":"consumer_concurrency"`) {
				return fmt.Errorf("expected direct 429 consumer_concurrency, got %d %s", directW.Code, directW.Body)
			}

			// Delegated callbacks carrying the gRPC x-delegation token succeed without deadlock.
			embedReq := httptest.NewRequest("POST", "/v1/embeddings", strings.NewReader(`{"model":"embed-default","input":"query"}`))
			embedReq.Header.Set("Authorization", "Bearer "+serviceToken)
			embedReq.Header.Set(delegation.HeaderOnBehalfOf, token)
			embedW := httptest.NewRecorder()
			router.ServeHTTP(embedW, embedReq)
			if embedW.Code != http.StatusOK {
				return fmt.Errorf("delegated embed failed: %d %s", embedW.Code, embedW.Body)
			}
			callbackEmbedID = embedW.Header().Get("X-Request-Id")

			rerankReq := httptest.NewRequest("POST", "/v1/rerank", strings.NewReader(`{"model":"rerank-default","query":"q","documents":["a"]}`))
			rerankReq.Header.Set("Authorization", "Bearer "+serviceToken)
			rerankReq.Header.Set(delegation.HeaderOnBehalfOf, token)
			rerankW := httptest.NewRecorder()
			router.ServeHTTP(rerankW, rerankReq)
			if rerankW.Code != http.StatusOK {
				return fmt.Errorf("delegated rerank failed: %d %s", rerankW.Code, rerankW.Body)
			}
			callbackRerankID = rerankW.Header().Get("X-Request-Id")
			return nil
		},
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rpc := grpc.NewServer()
	pb.RegisterKnowledgeServer(rpc, kbSrv)
	go func() { _ = rpc.Serve(listener) }()
	t.Cleanup(rpc.Stop)
	client, err := kb.New(listener.Addr().String(), "internal-only", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	registerMCP(router.Group("/mcp", Authenticate(v1Resolver), load), client, accounting, log, signer, slots, false)

	req := mcpPost(t.Context(), "/mcp", "2025-11-25", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search_knowledge","arguments":{"query":"hello"}}}`)
	req.Header.Set("Authorization", "Bearer alice-key")
	req.Header.Set("traceparent", "00-abcdef0123456789abcdef0123456789-00f067aa0ba902b7-01")
	w := serveKB(t, router, req, http.StatusOK)
	if strings.Contains(w.Body.String(), `"isError":true`) || directStatus != http.StatusTooManyRequests {
		t.Fatalf("round-trip search failed: direct=%d body=%s", directStatus, w.Body)
	}

	parentID := w.Header().Get("X-Request-Id")
	for _, childID := range []string{callbackEmbedID, callbackRerankID} {
		child, _, _, err := accounting.Request(t.Context(), childID)
		if err != nil || child.ProjectID != "alpha" || child.ConsumerID != "alice" ||
			child.CallerID != identity.KBCallerID || child.ParentRequestID == nil || *child.ParentRequestID != parentID ||
			child.TraceID == nil || *child.TraceID != "abcdef0123456789abcdef0123456789" {
			t.Fatalf("child request %s attribution mismatch: %+v, err=%v", childID, child, err)
		}
	}
}

type resolverFunc func(*http.Request) (identity.Principal, bool)

func (f resolverFunc) Resolve(r *http.Request) (identity.Principal, bool) { return f(r) }

func TestTraceparentAndMCPBatchToolCallID(t *testing.T) {
	// 1. Unit cases for strict W3C traceparent parsing.
	validCases := map[string]string{
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01":            "4bf92f3577b34da6a3ce929d0e0e4736",
		" 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00 ":          "4bf92f3577b34da6a3ce929d0e0e4736",
		"01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-futureext":  "4bf92f3577b34da6a3ce929d0e0e4736",
	}
	for raw, want := range validCases {
		got, ok := parseTraceparent(raw)
		if !ok || got != want {
			t.Fatalf("parseTraceparent(%q) = (%q, %t), want (%q, true)", raw, got, ok, want)
		}
	}
	for _, bad := range []string{
		"",
		"ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"00-00000000000000000000000000000000-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
		"00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
		"00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-zz",
	} {
		if got, ok := parseTraceparent(bad); ok {
			t.Fatalf("parseTraceparent(%q) unexpectedly accepted: %q", bad, got)
		}
	}

	// 2. X-Trace-Id precedence over traceparent.
	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	if got := resolveTraceID(req); got != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("traceparent fallback = %q", got)
	}
	req.Header.Set("X-Trace-Id", "explicit-trace")
	if got := resolveTraceID(req); got != "explicit-trace" {
		t.Fatalf("X-Trace-Id precedence = %q", got)
	}

	// 3. MCP single POST batching multiple tools/call persists distinct request_id and distinct non-empty tool_call_id.
	db := pgtest.Open(t)
	accounting := ledger.New(db)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rpc := grpc.NewServer()
	pb.RegisterKnowledgeServer(rpc, testKnowledge{accounting: accounting})
	go func() { _ = rpc.Serve(listener) }()
	t.Cleanup(rpc.Stop)
	client, err := kb.New(listener.Addr().String(), "internal-only", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	log := slog.New(slog.DiscardHandler)
	router := New(log, nil)
	RegisterMCP(router.Group("/mcp", Authenticate(identity.DefaultResolver{StaticToken: "door"})), client, accounting, log)

	batchBody := `[
		{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"list_knowledge","arguments":{"prefix":"empty/"}}},
		{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"list_knowledge","arguments":{"prefix":"empty/"}}}
	]`
	batchReq := mcpPost(t.Context(), "/mcp", "2025-03-26", batchBody)
	batchReq.Header.Set("traceparent", "00-11223344556677889900aabbccddeeff-00f067aa0ba902b7-01")
	w := serveKB(t, router, batchReq, http.StatusOK)

	var responses []map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &responses); err != nil || len(responses) != 2 {
		t.Fatalf("batch MCP response: %s (%v)", w.Body, err)
	}

	rows, err := accounting.Requests(t.Context(), ledger.Filter{
		TraceID: "11223344556677889900aabbccddeeff",
		Limit:   10,
	})
	if err != nil || len(rows) != 2 {
		t.Fatalf("batch ledger rows: %+v, err=%v", rows, err)
	}
	if rows[0].ID == rows[1].ID {
		t.Fatalf("batch calls reused request_id %q", rows[0].ID)
	}
	if rows[0].ToolCallID == nil || *rows[0].ToolCallID == "" ||
		rows[1].ToolCallID == nil || *rows[1].ToolCallID == "" ||
		*rows[0].ToolCallID == *rows[1].ToolCallID {
		t.Fatalf("batch calls missing distinct tool_call_id: %+v vs %+v", rows[0].ToolCallID, rows[1].ToolCallID)
	}
}
