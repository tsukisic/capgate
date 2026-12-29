package config

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/protocol"
)

func seedTestAuthEnv(t *testing.T) (ed25519.PrivateKey, string) {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	privB64 := base64.StdEncoding.EncodeToString(priv)
	t.Setenv("TEST_ADMIN_TOKEN", "management-only")
	t.Setenv("TEST_DELEGATION_PRIV", privB64)
	return priv, privB64
}

const testAuthYAML = `auth:
  admin_token_env: TEST_ADMIN_TOKEN
  delegation:
    private_key_env: TEST_DELEGATION_PRIV
    key_id: k1
`

func TestLoad(t *testing.T) {
	priv, _ := seedTestAuthEnv(t)
	file := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(file, []byte("listen: ':8080'\ndatabase:\n  url: postgres://file:5432/db\n"+testAuthYAML+"lifecycle:\n  max_request_duration: 20m\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CAPGATE_LISTEN", ":9090")
	t.Setenv("CAPGATE_DATABASE_URL", "postgres://env:5432/db")
	t.Setenv("CAPGATE_LIFECYCLE_MAX_REQUEST_DURATION", "1s")
	t.Setenv("CAPGATE_LIFECYCLE_DRAIN_TIMEOUT", "1s")
	cfg, err := Load(file)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Listen != ":9090" || cfg.Database.URL != "postgres://env:5432/db" || cfg.Auth.AdminToken != "management-only" || !cfg.Auth.Delegation.PrivateKey.Equal(priv) {
		t.Fatalf("environment override or auth loading missing: %+v", cfg.Auth)
	}
	if cfg.Lifecycle.MaxRequestDuration != 20*time.Minute || cfg.Lifecycle.DrainTimeout != 120*time.Second ||
		cfg.Lifecycle.SweepGrace != 2*time.Minute || cfg.Lifecycle.AdmittingTimeout != 2*time.Minute {
		t.Fatalf("lifecycle values: %+v", cfg.Lifecycle)
	}
	for _, tc := range []struct{ key, value, field string }{{"CAPGATE_DATABASE_URL", "", "database.url"}, {"CAPGATE_LISTEN", "bad", "listen"}} {
		t.Run(tc.field, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			_, err := Load(file)
			if err == nil || !strings.Contains(err.Error(), tc.field) {
				t.Fatalf("expected field %s, got %v", tc.field, err)
			}
		})
	}
}

func TestRouteValidationFields(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Config)
		want   string
	}{
		{"protocol", func(c *Config) { c.Upstreams[0].Protocol = "invalid" }, `upstreams[0].protocol: must be chat, responses, embedding or rerank`},
		{"duplicate upstream", func(c *Config) { c.Upstreams = append(c.Upstreams, c.Upstreams[0]) }, `upstreams[1].id: duplicate "up"`},
		{"embedding candidate on chat", func(c *Config) { c.Upstreams[0].Protocol = protocol.ProtocolEmbedding }, `capabilities[0].candidates[0].upstream: "up" serves embedding, capability kind is chat`},
		{"chat candidate on embedding", func(c *Config) { c.Capabilities[0].Kind = CapabilityEmbedding }, `capabilities[0].candidates[0].upstream: "up" serves chat, capability kind is embedding`},
		{"candidate count", func(c *Config) { c.Capabilities[0].Candidates = nil }, `capabilities[0].candidates: at least one candidate required`},
		{"unknown upstream", func(c *Config) { c.Capabilities[0].Candidates[0].Upstream = "missing" }, `capabilities[0].candidates[0].upstream: unknown upstream "missing"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := Config{Listen: ":8080", Upstreams: []Upstream{{ID: "up", BaseURL: "http://localhost", Protocol: "chat", APIKeyEnv: "KEY", MaxConcurrency: 1}}, Capabilities: []Capability{{Name: "chat", Kind: "chat", Candidates: []Candidate{{Upstream: "up", Model: "model"}}}}}
			c.Database.URL = "postgres://localhost/db"
			tc.change(&c)
			if err := c.validate(); err == nil || err.Error() != tc.want {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
		})
	}
}

func TestUpstreamProtocols(t *testing.T) {
	for _, name := range []string{"chat", "responses", "embedding", "rerank"} {
		t.Run(name, func(t *testing.T) {
			c := Config{Upstreams: []Upstream{{ID: "up", BaseURL: "https://example.test/v1", Protocol: protocol.Protocol(name), APIKeyEnv: "KEY", MaxConcurrency: 1}}}
			if err := c.validateRoutes(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestKBServiceToken(t *testing.T) {
	seedTestAuthEnv(t)
	file := filepath.Join(t.TempDir(), "config.yaml")
	body := "listen: ':8080'\ndatabase:\n  url: postgres://localhost/db\n" + testAuthYAML + "  kb_service_token_env: TEST_KB_SERVICE_TOKEN\n"
	if err := os.WriteFile(file, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, token, wantField, wantError string }{
		{"empty", "", "auth.kb_service_token_env", "non-empty environment variable"},
		{"same as admin", "management-only", "auth.admin_token_env", "must differ"},
		{"separate", "service-only-token", "", ""},
		{"development token rejected", DevelopmentKBServiceToken, "auth.kb_service_token_env", "set KB_SERVICE_TOKEN"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TEST_KB_SERVICE_TOKEN", tc.token)
			cfg, err := Load(file)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantField) || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("expected config error mentioning %q & %q, got %v", tc.wantField, tc.wantError, err)
				}
				return
			}
			if err != nil || cfg.Auth.KBServiceToken != tc.token {
				t.Fatalf("service token failed to load: %v", err)
			}
		})
	}
}

func TestKBAddress(t *testing.T) {
	seedTestAuthEnv(t)
	file := filepath.Join(t.TempDir(), "config.yaml")
	body := "listen: ':8080'\ndatabase:\n  url: postgres://localhost/db\nkb:\n  address: localhost:50051\n" + testAuthYAML + "  kb_service_token_env: TEST_KB_SERVICE_TOKEN\n"
	if err := os.WriteFile(file, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_KB_SERVICE_TOKEN", "service-only")
	for _, address := range []string{"", "kb:50051", "[::1]:50051"} {
		t.Setenv("CAPGATE_KB_ADDRESS", address)
		cfg, err := Load(file)
		if err != nil || cfg.KB.Address != address {
			t.Fatalf("address %q: got %q, %v", address, cfg.KB.Address, err)
		}
	}
	for _, address := range []string{"http://kb:50051", ":50051", "kb:65536"} {
		t.Setenv("CAPGATE_KB_ADDRESS", address)
		if _, err := Load(file); err == nil || !strings.Contains(err.Error(), "kb.address") {
			t.Fatalf("address %q: want kb.address validation error, got %v", address, err)
		}
	}
	t.Setenv("CAPGATE_KB_ADDRESS", "kb:50051")
	body = strings.ReplaceAll(body, "  kb_service_token_env: TEST_KB_SERVICE_TOKEN", "  kb_service_token_env: ''")
	if err := os.WriteFile(file, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(file); err == nil || !strings.Contains(err.Error(), "auth.kb_service_token_env") {
		t.Fatalf("expected missing token configuration error, got %v", err)
	}
}

func TestLoadAPIKeyAuth(t *testing.T) {
	priv, privB64 := seedTestAuthEnv(t)
	oldPub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	oldKeysJSON, err := json.Marshal(map[string]string{"k0": base64.StdEncoding.EncodeToString(oldPub)})
	if err != nil {
		t.Fatal(err)
	}

	file := filepath.Join(t.TempDir(), "config.yaml")
	body := "listen: ':8080'\ndatabase:\n  url: postgres://localhost/gw\nauth:\n  kb_service_token_env: TEST_SERVICE_TOKEN\n"
	if err := os.WriteFile(file, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_SERVICE_TOKEN", "internal-only")
	t.Setenv("TEST_DELEGATION_OLD_PUBS", string(oldKeysJSON))
	for _, tc := range []struct{ env, kid, privEnv, oldEnv, want string }{
		{"", "k1", "TEST_DELEGATION_PRIV", "", "auth.admin_token_env"},
		{"UNSET_TEST_ADMIN_TOKEN", "k1", "TEST_DELEGATION_PRIV", "", "auth.admin_token_env"},
		{"TEST_SERVICE_TOKEN", "k1", "TEST_DELEGATION_PRIV", "", "must differ"},
		{"TEST_ADMIN_TOKEN", "", "TEST_DELEGATION_PRIV", "", "auth.delegation.key_id"},
		{"TEST_ADMIN_TOKEN", "k1", "", "", "auth.delegation.private_key_env"},
		{"TEST_ADMIN_TOKEN", "k1", "UNSET_DELEGATION_PRIV", "", "auth.delegation.private_key_env"},
		{"TEST_ADMIN_TOKEN", "k1", "TEST_DELEGATION_PRIV", "", ""},
		{"TEST_ADMIN_TOKEN", "k1", "TEST_DELEGATION_PRIV", "TEST_DELEGATION_OLD_PUBS", ""},
	} {
		t.Run(tc.env+"/"+tc.kid+"/"+tc.privEnv, func(t *testing.T) {
			t.Setenv("CAPGATE_AUTH_ADMIN_TOKEN_ENV", tc.env)
			t.Setenv("CAPGATE_AUTH_DELEGATION_KEY_ID", tc.kid)
			t.Setenv("CAPGATE_AUTH_DELEGATION_PRIVATE_KEY_ENV", tc.privEnv)
			t.Setenv("CAPGATE_AUTH_DELEGATION_OLD_PUBLIC_KEYS_ENV", tc.oldEnv)
			cfg, err := Load(file)
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("expected %q, got %v", tc.want, err)
				}
				return
			}
			if err != nil || cfg.Auth.AdminToken != "management-only" || !cfg.Auth.Delegation.PrivateKey.Equal(priv) || cfg.Auth.Delegation.KeyID != "k1" {
				t.Fatalf("could not load multi-tenant auth: %v", err)
			}
			if tc.oldEnv != "" && !cfg.Auth.Delegation.OldPublicKeys["k0"].Equal(oldPub) {
				t.Fatalf("old public keys not loaded: %+v", cfg.Auth.Delegation.OldPublicKeys)
			}
		})
	}
	t.Run("rejects development KB service token", func(t *testing.T) {
		t.Setenv("CAPGATE_AUTH_ADMIN_TOKEN_ENV", "TEST_ADMIN_TOKEN")
		t.Setenv("CAPGATE_AUTH_DELEGATION_KEY_ID", "k1")
		t.Setenv("CAPGATE_AUTH_DELEGATION_PRIVATE_KEY_ENV", "TEST_DELEGATION_PRIV")
		t.Setenv("TEST_SERVICE_TOKEN", DevelopmentKBServiceToken)
		if _, err := Load(file); err == nil || !strings.Contains(err.Error(), "KB_SERVICE_TOKEN") {
			t.Fatalf("expected development KB service token rejection, got %v", err)
		}
	})
	t.Run("rejects invalid delegation key without leaking secret", func(t *testing.T) {
		const fakeSecret = "super-secret-invalid-key-material"
		t.Setenv("CAPGATE_AUTH_ADMIN_TOKEN_ENV", "TEST_ADMIN_TOKEN")
		t.Setenv("CAPGATE_AUTH_DELEGATION_KEY_ID", "k1")
		t.Setenv("CAPGATE_AUTH_DELEGATION_PRIVATE_KEY_ENV", "TEST_BAD_DELEGATION_PRIV")
		t.Setenv("TEST_BAD_DELEGATION_PRIV", fakeSecret)
		_, err := Load(file)
		if err == nil || !strings.Contains(err.Error(), "auth.delegation.private_key_env") || strings.Contains(err.Error(), fakeSecret) {
			t.Fatalf("unexpected delegation key error: %v", err)
		}
	})
	t.Run("rejects colliding old kid", func(t *testing.T) {
		colliding, _ := json.Marshal(map[string]string{"k1": base64.StdEncoding.EncodeToString(oldPub)})
		t.Setenv("CAPGATE_AUTH_ADMIN_TOKEN_ENV", "TEST_ADMIN_TOKEN")
		t.Setenv("CAPGATE_AUTH_DELEGATION_KEY_ID", "k1")
		t.Setenv("CAPGATE_AUTH_DELEGATION_PRIVATE_KEY_ENV", "TEST_DELEGATION_PRIV")
		t.Setenv("CAPGATE_AUTH_DELEGATION_OLD_PUBLIC_KEYS_ENV", "TEST_COLLIDING_OLD")
		t.Setenv("TEST_COLLIDING_OLD", string(colliding))
		if _, err := Load(file); err == nil || !strings.Contains(err.Error(), "duplicates") {
			t.Fatalf("expected duplicate kid rejection, got %v", err)
		}
	})
	t.Run("example config loads with multi-tenant secrets", func(t *testing.T) {
		t.Setenv("CAPGATE_ADMIN_TOKEN", "example-admin-secret")
		t.Setenv("CAPGATE_KB_SERVICE_TOKEN", "example-kb-secret")
		t.Setenv("CAPGATE_DELEGATION_PRIVATE_KEY", privB64)
		cfg, err := Load(filepath.Join("..", "..", "config.example.yaml"))
		if err != nil || cfg.Auth.AdminToken != "example-admin-secret" || cfg.Auth.Delegation.KeyID != "k1" || cfg.Proxy.FirstOutputTimeout != 45*time.Second {
			t.Fatalf("example config failed to load: %+v proxy=%+v, %v", cfg.Auth, cfg.Proxy, err)
		}
		if cfg.ProvidersFile != "providers.example.yaml" || len(cfg.Upstreams) != 4 || len(cfg.Capabilities) != 4 {
			t.Fatalf("example providers not loaded: providers_file=%q upstreams=%d caps=%d", cfg.ProvidersFile, len(cfg.Upstreams), len(cfg.Capabilities))
		}
		if cfg.Capabilities[0].Name != "chat-default" || cfg.Capabilities[0].Metadata == nil || cfg.Capabilities[0].Metadata.ContextWindow <= 0 {
			t.Fatalf("example capability metadata missing: %+v", cfg.Capabilities[0])
		}
	})
}

func TestAdmissionRPMConfigValidationAndEnv(t *testing.T) {
	seedTestAuthEnv(t)
	const base = "listen: ':8080'\ndatabase:\n  url: postgres://localhost/db\n" + testAuthYAML

	t.Run("defaults disabled", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(file, []byte(base), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(file)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Admission.RPM != 0 || cfg.Admission.RPMBurst != 0 {
			t.Fatalf("unexpected admission defaults: %+v", cfg.Admission)
		}
	})

	t.Run("yaml and env overrides", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "config.yaml")
		yaml := base + "admission:\n  rpm: 60\n  rpm_burst: 10\n"
		if err := os.WriteFile(file, []byte(yaml), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(file)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Admission.RPM != 60 || cfg.Admission.RPMBurst != 10 {
			t.Fatalf("yaml admission mismatch: %+v", cfg.Admission)
		}

		t.Setenv("CAPGATE_ADMISSION_RPM", "120")
		t.Setenv("CAPGATE_ADMISSION_RPM_BURST", "20")
		cfg, err = Load(file)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Admission.RPM != 120 || cfg.Admission.RPMBurst != 20 {
			t.Fatalf("env admission mismatch: %+v", cfg.Admission)
		}
	})

	for _, tc := range []struct {
		name, extra, wantErr string
	}{
		{"negative rpm", "admission:\n  rpm: -1\n", "admission.rpm"},
		{"negative burst", "admission:\n  rpm: 60\n  rpm_burst: -1\n", "admission.rpm_burst"},
		{"burst without rpm", "admission:\n  rpm_burst: 10\n", "admission.rpm_burst"},
		{"unknown field rejected", "admission:\n  bogus: 1\n", "bogus"},
	} {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(file, []byte(base+tc.extra), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := Load(file); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("want error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestProxyFirstOutputTimeoutValidation(t *testing.T) {
	seedTestAuthEnv(t)
	const base = "listen: ':8080'\ndatabase:\n  url: postgres://localhost/db\n" + testAuthYAML
	for _, tc := range []struct {
		name    string
		extra   string
		wantErr string
		want    time.Duration
	}{
		{"default", "", "", 45 * time.Second},
		{"min bound", "proxy:\n  first_output_timeout: 1s\n", "", time.Second},
		{"max bound", "proxy:\n  first_output_timeout: 10m\n", "", 10 * time.Minute},
		{"below min", "proxy:\n  first_output_timeout: 999ms\n", "proxy.first_output_timeout", 0},
		{"zero", "proxy:\n  first_output_timeout: 0s\n", "proxy.first_output_timeout", 0},
		{"negative", "proxy:\n  first_output_timeout: -1s\n", "proxy.first_output_timeout", 0},
		{"above max", "proxy:\n  first_output_timeout: 10m1s\n", "proxy.first_output_timeout", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(file, []byte(base+tc.extra), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(file)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("want %q, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Proxy.FirstOutputTimeout != tc.want {
				t.Fatalf("got %s, want %s", cfg.Proxy.FirstOutputTimeout, tc.want)
			}
		})
	}
}

func TestLifecycleSweepGraceAndAdmittingTimeout(t *testing.T) {
	seedTestAuthEnv(t)
	const base = "listen: ':8080'\ndatabase:\n  url: postgres://localhost/db\n" + testAuthYAML + "lifecycle:\n"
	for _, tc := range []struct {
		name, extra, wantErr string
		wantGrace            time.Duration
		wantAdmitting        time.Duration
	}{
		{"defaults", "  max_request_duration: 10m\n", "", 2 * time.Minute, 2 * time.Minute},
		{"zero grace", "  sweep_grace: 0s\n  admitting_timeout: 30s\n", "", 0, 30 * time.Second},
		{"max bounds", "  sweep_grace: 1h\n  admitting_timeout: 1h\n", "", time.Hour, time.Hour},
		{"negative grace", "  sweep_grace: -1s\n", "lifecycle.sweep_grace", 0, 0},
		{"overlong grace", "  sweep_grace: 61m\n", "lifecycle.sweep_grace", 0, 0},
		{"zero admitting", "  admitting_timeout: 0s\n", "lifecycle.admitting_timeout", 0, 0},
		{"negative admitting", "  admitting_timeout: -1s\n", "lifecycle.admitting_timeout", 0, 0},
		{"overlong admitting", "  admitting_timeout: 61m\n", "lifecycle.admitting_timeout", 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(file, []byte(base+tc.extra), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(file)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("want %q, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Lifecycle.SweepGrace != tc.wantGrace || cfg.Lifecycle.AdmittingTimeout != tc.wantAdmitting {
				t.Fatalf("got grace=%s admitting=%s, want grace=%s admitting=%s",
					cfg.Lifecycle.SweepGrace, cfg.Lifecycle.AdmittingTimeout, tc.wantGrace, tc.wantAdmitting)
			}
		})
	}
}

func TestLoadCapabilityPrice(t *testing.T) {
	seedTestAuthEnv(t)
	const configPrefix = `
listen: ":8080"
database:
  url: postgres://localhost/db
` + testAuthYAML + `upstreams:
  - {id: up, base_url: "http://localhost/v1", protocol: rerank, max_concurrency: 1}
capabilities:
  - name: rank
    kind: rerank
    candidates: [{upstream: up, model: actual}]
    price: `
	for _, tc := range []struct {
		name, yaml, wantError string
	}{
		{"optional", "null", ""},
		{"per call", "{currency: CNY, per_call: 1000}", ""},
		{"token rates", "{currency: USD, input_per_mtok: 9007199254740991, cached_input_per_mtok: 0}", ""},
		{"empty", "{}", "currency"},
		{"missing rates", "{currency: CNY}", "at least one"},
		{"invalid currency", "{currency: ZZZ, per_call: 1}", "currency"},
		{"no currency code", "{currency: XXX, per_call: 1}", "currency"},
		{"negative", "{currency: CNY, input_per_mtok: -1}", "input_per_mtok"},
		{"too large", "{currency: CNY, per_call: 9007199254740992}", "per_call"},
		{"overflowing int64", "{currency: CNY, per_call: 9223372036854775808}", "per_call"},
		{"fractional", "{currency: CNY, per_call: 1.5}", "per_call"},
		{"boolean", "{currency: CNY, per_call: true}", "per_call"},
		{"quoted number", "{currency: CNY, per_call: '1000'}", "per_call"},
		{"zero per call", "{currency: CNY, per_call: 0}", "per_call"},
		{"mixed modes", "{currency: CNY, per_call: 1, output_per_mtok: 0}", "per_call"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(file, []byte(configPrefix+tc.yaml+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(file)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("want %q, got %v", tc.wantError, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			price := cfg.Capabilities[0].Price
			switch tc.name {
			case "optional":
				if price != nil {
					t.Fatalf("expected absent price, got %+v", price)
				}
			case "per call":
				if price == nil || price.PerCall == nil || *price.PerCall != 1000 {
					t.Fatalf("expected per-call price, got %+v", price)
				}
			case "token rates":
				if price == nil || price.CachedInputPerMTok == nil || *price.CachedInputPerMTok != 0 || price.PerCall != nil {
					t.Fatalf("expected token rates with explicit free cache, got %+v", price)
				}
			}
		})
	}
}

func TestRedisConfigValidationAndEnv(t *testing.T) {
	seedTestAuthEnv(t)
	const base = "listen: ':8080'\ndatabase:\n  url: postgres://localhost/db\n" + testAuthYAML

	t.Run("defaults when omitted", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(file, []byte(base), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(file)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Redis.URL != "" ||
			cfg.Redis.DialTimeout != 2*time.Second ||
			cfg.Redis.ReadTimeout != 2*time.Second ||
			cfg.Redis.WriteTimeout != 2*time.Second ||
			cfg.Redis.LeaseTTL != 30*time.Second ||
			cfg.Redis.RenewInterval != 10*time.Second ||
			cfg.Redis.EntitlementL1TTL != 30*time.Second ||
			cfg.Redis.EntitlementL1Size != 4096 ||
			cfg.Redis.EntitlementL2TTL != 10*time.Minute ||
			cfg.Redis.NegativeKeyTTL != 60*time.Second ||
			cfg.Redis.NegativeKeyMaxEntries != 10000 ||
			cfg.Redis.PGFallbackTimeout != 2*time.Second {
			t.Fatalf("unexpected redis defaults: %+v", cfg.Redis)
		}
	})

	t.Run("env overrides", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(file, []byte(base), 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("CAPGATE_REDIS_URL", "rediss://redis.internal:6380/1")
		t.Setenv("CAPGATE_REDIS_LEASE_TTL", "45s")
		t.Setenv("CAPGATE_REDIS_RENEW_INTERVAL", "15s")
		t.Setenv("CAPGATE_REDIS_NEGATIVE_KEY_MAX_ENTRIES", "500")
		cfg, err := Load(file)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Redis.URL != "rediss://redis.internal:6380/1" ||
			cfg.Redis.LeaseTTL != 45*time.Second ||
			cfg.Redis.RenewInterval != 15*time.Second ||
			cfg.Redis.NegativeKeyMaxEntries != 500 {
			t.Fatalf("env override mismatch: %+v", cfg.Redis)
		}
	})

	for _, tc := range []struct {
		name, yaml, want string
	}{
		{"invalid scheme", "redis:\n  url: http://localhost:6379\n", "redis.url"},
		{"missing host", "redis:\n  url: redis:///0\n", "redis.url"},
		{"invalid port", "redis:\n  url: redis://localhost:70000/0\n", "redis.url"},
		{"zero lease ttl", "redis:\n  lease_ttl: 0s\n", "redis.lease_ttl"},
		{"overlong lease ttl", "redis:\n  lease_ttl: 11m\n", "redis.lease_ttl"},
		{"renew >= lease", "redis:\n  lease_ttl: 10s\n  renew_interval: 10s\n", "redis.renew_interval"},
		{"negative renew", "redis:\n  renew_interval: -1s\n", "redis.renew_interval"},
		{"zero dial timeout", "redis:\n  dial_timeout: 0s\n", "redis.dial_timeout"},
		{"zero l1 size", "redis:\n  entitlement_l1_size: 0\n", "redis.entitlement_l1_size"},
		{"zero neg max", "redis:\n  negative_key_max_entries: 0\n", "redis.negative_key_max_entries"},
		{"zero pg fallback", "redis:\n  pg_fallback_timeout: 0s\n", "redis.pg_fallback_timeout"},
	} {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(file, []byte(base+tc.yaml), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := Load(file); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want error containing %q, got %v", tc.want, err)
			}
		})
	}
}

func TestKafkaWorkerConfigValidationAndEnv(t *testing.T) {
	seedTestAuthEnv(t)
	const base = "listen: ':8080'\ndatabase:\n  url: postgres://localhost/db\n" + testAuthYAML

	t.Run("defaults when omitted", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(file, []byte(base), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(file)
		if err != nil {
			t.Fatal(err)
		}
		if len(cfg.Kafka.Brokers) != 0 ||
			cfg.Kafka.UsageTopic != "usage.v1" ||
			cfg.Kafka.EntitlementTopic != "entitlement.v1" ||
			cfg.Kafka.ProduceTimeout != 5*time.Second ||
			cfg.Kafka.ClientID != "capgate" ||
			cfg.Worker.RelayInterval != 100*time.Millisecond ||
			cfg.Worker.RelayBatchSize != 200 ||
			cfg.Worker.OutboxRetention != 168*time.Hour ||
			cfg.Worker.SettleGroup != "capgate-settler" ||
			cfg.Worker.RollupGroup != "capgate-rollup" ||
			cfg.Worker.SettleBatchSize != 200 ||
			cfg.Worker.HealthListen != ":8081" ||
			cfg.Worker.TopicPartitions != 3 {
			t.Fatalf("unexpected defaults: kafka=%+v worker=%+v", cfg.Kafka, cfg.Worker)
		}
	})

	t.Run("env overrides including comma-separated brokers", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(file, []byte(base), 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("CAPGATE_KAFKA_BROKERS", "kafka-1:9092, kafka-2:9093")
		t.Setenv("CAPGATE_KAFKA_USAGE_TOPIC", "custom.usage.v1")
		t.Setenv("CAPGATE_KAFKA_PRODUCE_TIMEOUT", "8s")
		t.Setenv("CAPGATE_WORKER_RELAY_INTERVAL", "250ms")
		t.Setenv("CAPGATE_WORKER_RELAY_BATCH_SIZE", "50")
		t.Setenv("CAPGATE_WORKER_OUTBOX_RETENTION", "24h")
		t.Setenv("CAPGATE_WORKER_SETTLE_GROUP", "custom-settler")
		t.Setenv("CAPGATE_WORKER_ROLLUP_GROUP", "custom-rollup")
		t.Setenv("CAPGATE_WORKER_SETTLE_BATCH_SIZE", "100")
		t.Setenv("CAPGATE_WORKER_HEALTH_LISTEN", "127.0.0.1:18081")
		t.Setenv("CAPGATE_WORKER_TOPIC_PARTITIONS", "6")

		cfg, err := Load(file)
		if err != nil {
			t.Fatal(err)
		}
		if len(cfg.Kafka.Brokers) != 2 ||
			cfg.Kafka.Brokers[0] != "kafka-1:9092" ||
			cfg.Kafka.Brokers[1] != "kafka-2:9093" ||
			cfg.Kafka.UsageTopic != "custom.usage.v1" ||
			cfg.Kafka.ProduceTimeout != 8*time.Second ||
			cfg.Worker.RelayInterval != 250*time.Millisecond ||
			cfg.Worker.RelayBatchSize != 50 ||
			cfg.Worker.OutboxRetention != 24*time.Hour ||
			cfg.Worker.SettleGroup != "custom-settler" ||
			cfg.Worker.RollupGroup != "custom-rollup" ||
			cfg.Worker.SettleBatchSize != 100 ||
			cfg.Worker.HealthListen != "127.0.0.1:18081" ||
			cfg.Worker.TopicPartitions != 6 {
			t.Fatalf("env override mismatch: kafka=%+v worker=%+v", cfg.Kafka, cfg.Worker)
		}

		t.Setenv("CAPGATE_WORKER_HEALTH_LISTEN", "")
		cfg, err = Load(file)
		if err != nil || cfg.Worker.HealthListen != "" {
			t.Fatalf("empty CAPGATE_WORKER_HEALTH_LISTEN should disable health server, got %q err=%v", cfg.Worker.HealthListen, err)
		}

		t.Setenv("CAPGATE_KAFKA_BROKERS", "")
		cfg, err = Load(file)
		if err != nil {
			t.Fatal(err)
		}
		if len(cfg.Kafka.Brokers) != 0 {
			t.Fatalf("empty CAPGATE_KAFKA_BROKERS should clear brokers, got %v", cfg.Kafka.Brokers)
		}
	})

	t.Run("instance_id env override and automatic default", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(file, []byte(base), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(file)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.InstanceID != "" {
			t.Fatalf("expected empty instance_id by default, got %q", cfg.InstanceID)
		}
		id1 := cfg.EffectiveInstanceID()
		id2 := cfg.EffectiveInstanceID()
		if id1 == "" || id2 == "" || id1 == id2 || strings.ContainsAny(id1, " \t\r\n") {
			t.Fatalf("unexpected generated EffectiveInstanceID values: %q, %q", id1, id2)
		}

		t.Setenv("CAPGATE_INSTANCE_ID", "gw-a")
		cfg, err = Load(file)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.InstanceID != "gw-a" || cfg.EffectiveInstanceID() != "gw-a" {
			t.Fatalf("CAPGATE_INSTANCE_ID override failed: instance_id=%q effective=%q", cfg.InstanceID, cfg.EffectiveInstanceID())
		}

		t.Setenv("CAPGATE_INSTANCE_ID", "bad instance")
		if _, err := Load(file); err == nil || !strings.Contains(err.Error(), "instance_id") {
			t.Fatalf("expected instance_id validation error, got %v", err)
		}
	})

	for _, tc := range []struct {
		name, yaml, want string
	}{
		{"bad broker", "kafka:\n  brokers: ['not-a-hostport']\n", "kafka.brokers[0]"},
		{"bad broker port", "kafka:\n  brokers: ['kafka:70000']\n", "kafka.brokers[0]"},
		{"empty usage topic", "kafka:\n  usage_topic: ''\n", "kafka.usage_topic"},
		{"zero produce timeout", "kafka:\n  produce_timeout: 0s\n", "kafka.produce_timeout"},
		{"zero relay interval", "worker:\n  relay_interval: 0s\n", "worker.relay_interval"},
		{"zero relay batch", "worker:\n  relay_batch_size: 0\n", "worker.relay_batch_size"},
		{"negative retention", "worker:\n  outbox_retention: -1h\n", "worker.outbox_retention"},
		{"empty settle group", "worker:\n  settle_group: ''\n", "worker.settle_group"},
		{"zero settle batch", "worker:\n  settle_batch_size: 0\n", "worker.settle_batch_size"},
		{"bad health listen", "worker:\n  health_listen: 'bad'\n", "worker.health_listen"},
		{"bad health listen port", "worker:\n  health_listen: ':70000'\n", "worker.health_listen"},
		{"zero topic partitions", "worker:\n  topic_partitions: 0\n", "worker.topic_partitions"},
	} {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(file, []byte(base+tc.yaml), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := Load(file); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want error containing %q, got %v", tc.want, err)
			}
		})
	}
}

func TestCapabilityRoutingConfigValidation(t *testing.T) {
	seedTestAuthEnv(t)
	const prefix = `
listen: ":8080"
database:
  url: postgres://localhost/db
` + testAuthYAML + `upstreams:
  - {id: u1, base_url: "http://localhost/v1", protocol: chat, max_concurrency: 2}
  - {id: u2, base_url: "http://localhost/v1", protocol: chat, max_concurrency: 2}
capabilities:
  - name: chat-pool
    kind: chat
`
	t.Run("valid weighted routing with within_turn affinity and cooldown", func(t *testing.T) {
		body := prefix + `    routing:
      strategy: weighted
      affinity: within_turn
      cooldown:
        base_duration: 10s
        max_duration: 2m
        failure_threshold: 3
    candidates:
      - {upstream: u1, model: m1, weight: 3}
      - {upstream: u2, model: m2, weight: 1}
`
		file := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(file, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(file)
		if err != nil {
			t.Fatal(err)
		}
		r := cfg.Capabilities[0].Routing
		if r.EffectiveStrategy() != RouteWeighted || r.EffectiveAffinity() != AffinityWithinTurn ||
			r.Cooldown.BaseDuration != 10*time.Second || r.Cooldown.MaxDuration != 2*time.Minute ||
			r.Cooldown.FailureThreshold != 3 || cfg.Capabilities[0].Candidates[0].EffectiveWeight() != 3 {
			t.Fatalf("unexpected routing config: %+v", cfg.Capabilities[0])
		}
	})

	for _, tc := range []struct{ name, extra, want string }{
		{"bad strategy", "    routing:\n      strategy: random\n    candidates: [{upstream: u1, model: m1}]\n", "routing.strategy"},
		{"bad affinity", "    routing:\n      affinity: forever\n    candidates: [{upstream: u1, model: m1}]\n", "routing.affinity"},
		{"base > max", "    routing:\n      cooldown:\n        base_duration: 3m\n        max_duration: 1m\n    candidates: [{upstream: u1, model: m1}]\n", "routing.cooldown.base_duration"},
		{"negative weight", "    candidates: [{upstream: u1, model: m1, weight: -1}]\n", "candidates[0].weight"},
		{"huge weight", "    candidates: [{upstream: u1, model: m1, weight: 1001}]\n", "candidates[0].weight"},
	} {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(file, []byte(prefix+tc.extra), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := Load(file); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
		})
	}
}

func TestMCPConfigValidation(t *testing.T) {
	seedTestAuthEnv(t)
	const base = `listen: ":8080"
database:
  url: postgres://localhost/db
` + testAuthYAML

	t.Run("defaults_and_explicit_zero_threshold", func(t *testing.T) {
		yaml := base + `mcp:
  on_demand_threshold: 0
mcp_upstreams:
  - id: tools_a-1
    url: "https://mcp.example.com/v1?mode=stateless"
    api_key_env: REMOTE_MCP_KEY
    price:
      currency: CNY
      per_call: 2500
`
		file := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(file, []byte(yaml), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(file)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.MCP.OnDemandThreshold == nil || cfg.MCP.EffectiveOnDemandThreshold() != 0 {
			t.Fatalf("expected explicit 0 threshold, got %+v", cfg.MCP)
		}
		if (MCPConfig{}).EffectiveOnDemandThreshold() != DefaultMCPOnDemandThreshold {
			t.Fatalf("nil threshold default = %d, want %d", (MCPConfig{}).EffectiveOnDemandThreshold(), DefaultMCPOnDemandThreshold)
		}
		if len(cfg.MCPUpstreams) != 1 {
			t.Fatalf("mcp_upstreams len = %d", len(cfg.MCPUpstreams))
		}
		u := cfg.MCPUpstreams[0]
		if u.Timeout != DefaultMCPTimeout || u.MaxResponseBytes != DefaultMCPMaxResponseBytes || u.CatalogTTL != DefaultMCPCatalogTTL {
			t.Fatalf("unexpected defaults: %+v", u)
		}
		if u.Price == nil || u.Price.PerCall == nil || *u.Price.PerCall != 2500 {
			t.Fatalf("unexpected price: %+v", u.Price)
		}
		goDefaults := (MCPUpstream{ID: "x", URL: "https://x.test/mcp"}).WithDefaults()
		if goDefaults.Timeout != DefaultMCPTimeout || goDefaults.MaxResponseBytes != DefaultMCPMaxResponseBytes || goDefaults.CatalogTTL != DefaultMCPCatalogTTL {
			t.Fatalf("WithDefaults mismatch: %+v", goDefaults)
		}
	})

	cases := []struct {
		name string
		yaml string
		want string
	}{
		{"negative threshold", "mcp:\n  on_demand_threshold: -1\n", "mcp.on_demand_threshold"},
		{"threshold too large", "mcp:\n  on_demand_threshold: 10001\n", "mcp.on_demand_threshold"},
		{"missing id", "mcp_upstreams:\n  - url: https://mcp.example/v1\n", "mcp_upstreams[0].id: required"},
		{"uppercase id", "mcp_upstreams:\n  - id: BadID\n    url: https://mcp.example/v1\n", "mcp_upstreams[0].id"},
		{"double underscore id", "mcp_upstreams:\n  - id: bad__id\n    url: https://mcp.example/v1\n", "mcp_upstreams[0].id"},
		{"trailing underscore id", "mcp_upstreams:\n  - id: team_\n    url: https://mcp.example/v1\n", "mcp_upstreams[0].id"},
		{"duplicate id", "mcp_upstreams:\n  - id: dup\n    url: https://a.example/mcp\n  - id: dup\n    url: https://b.example/mcp\n", "mcp_upstreams[1].id: duplicate"},
		{"non http url", "mcp_upstreams:\n  - id: s1\n    url: ftp://mcp.example/v1\n", "mcp_upstreams[0].url"},
		{"url with userinfo", "mcp_upstreams:\n  - id: s1\n    url: https://user:pass@mcp.example/v1\n", "mcp_upstreams[0].url"},
		{"url with fragment", "mcp_upstreams:\n  - id: s1\n    url: https://mcp.example/v1#frag\n", "mcp_upstreams[0].url"},
		{"api_key_env whitespace", "mcp_upstreams:\n  - id: s1\n    url: https://mcp.example/v1\n    api_key_env: \"BAD KEY\"\n", "mcp_upstreams[0].api_key_env"},
		{"timeout negative", "mcp_upstreams:\n  - id: s1\n    url: https://mcp.example/v1\n    timeout: -1s\n", "mcp_upstreams[0].timeout"},
		{"timeout too large", "mcp_upstreams:\n  - id: s1\n    url: https://mcp.example/v1\n    timeout: 6m\n", "mcp_upstreams[0].timeout"},
		{"max_response_bytes negative", "mcp_upstreams:\n  - id: s1\n    url: https://mcp.example/v1\n    max_response_bytes: -1\n", "mcp_upstreams[0].max_response_bytes"},
		{"max_response_bytes too large", "mcp_upstreams:\n  - id: s1\n    url: https://mcp.example/v1\n    max_response_bytes: 33554433\n", "mcp_upstreams[0].max_response_bytes"},
		{"catalog_ttl too large", "mcp_upstreams:\n  - id: s1\n    url: https://mcp.example/v1\n    catalog_ttl: 25h\n", "mcp_upstreams[0].catalog_ttl"},
		{"token price rejected", "mcp_upstreams:\n  - id: s1\n    url: https://mcp.example/v1\n    price:\n      currency: CNY\n      input_per_mtok: 100\n", "only support per_call pricing"},
		{"mixed per_call and token price rejected", "mcp_upstreams:\n  - id: s1\n    url: https://mcp.example/v1\n    price:\n      currency: CNY\n      per_call: 100\n      output_per_mtok: 100\n", "per_call"},
		{"zero per_call rejected", "mcp_upstreams:\n  - id: s1\n    url: https://mcp.example/v1\n    price:\n      currency: CNY\n      per_call: 0\n", "per_call"},
		{"float per_call rejected by decodePriceInput", "mcp_upstreams:\n  - id: s1\n    url: https://mcp.example/v1\n    price:\n      currency: CNY\n      per_call: 12.5\n", "per_call: expected an int64 integer"},
		{"unknown field rejected by UnmarshalExact", "mcp_upstreams:\n  - id: s1\n    url: https://mcp.example/v1\n    bogus: 1\n", "bogus"},
	}

	for _, tc := range cases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(file, []byte(base+tc.yaml), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := Load(file); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want error containing %q, got %v", tc.want, err)
			}
		})
	}
}

func TestProvidersFileSplitAndOverrides(t *testing.T) {
	seedTestAuthEnv(t)
	const base = "listen: ':8080'\ndatabase:\n  url: postgres://localhost/db\n" + testAuthYAML

	const catalogYAML = `upstreams:
  - id: u-ext
    base_url: "https://api.example.com/v1"
    protocol: chat
    api_key_env: EXT_KEY
    max_concurrency: 5
mcp_upstreams:
  - id: ext-mcp
    url: "https://mcp.example.com/v1"
    price:
      currency: CNY
      per_call: 500
capabilities:
  - name: ds-flash
    kind: chat
    metadata:
      display_name: "DeepSeek Flash"
      context_window: 131072
      max_output_tokens: 8192
      reasoning_levels: ["low", "high"]
    price:
      currency: USD
      input_per_mtok: 100000
      output_per_mtok: 200000
    candidates:
      - upstream: u-ext
        model: deepseek-chat
`

	t.Run("relative providers_file resolves against config directory", func(t *testing.T) {
		dir := t.TempDir()
		sub := filepath.Join(dir, "catalog")
		if err := os.MkdirAll(sub, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sub, "providers.yaml"), []byte(catalogYAML), 0o600); err != nil {
			t.Fatal(err)
		}
		cfgFile := filepath.Join(dir, "config.yaml")
		if err := os.WriteFile(cfgFile, []byte(base+"providers_file: catalog/providers.yaml\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(cfgFile)
		if err != nil {
			t.Fatal(err)
		}
		if len(cfg.Upstreams) != 1 || cfg.Upstreams[0].ID != "u-ext" ||
			len(cfg.Capabilities) != 1 || cfg.Capabilities[0].Name != "ds-flash" ||
			cfg.Capabilities[0].Metadata == nil || cfg.Capabilities[0].Metadata.DisplayName != "DeepSeek Flash" ||
			len(cfg.MCPUpstreams) != 1 || cfg.MCPUpstreams[0].Timeout != DefaultMCPTimeout {
			t.Fatalf("unexpected catalog loaded: up=%+v cap=%+v mcp=%+v", cfg.Upstreams, cfg.Capabilities, cfg.MCPUpstreams)
		}
	})

	for _, tc := range []struct {
		name   string
		inline string
		want   string
	}{
		{"inline upstreams", "upstreams:\n  - {id: u1, base_url: 'http://localhost/v1', protocol: chat, max_concurrency: 1}\n", "upstreams"},
		{"inline mcp_upstreams", "mcp_upstreams:\n  - {id: m1, url: 'https://mcp.example.com/v1'}\n", "mcp_upstreams"},
		{"inline capabilities", "capabilities:\n  - {name: c1, kind: chat, candidates: [{upstream: u1, model: m1}]}\n", "capabilities"},
	} {
		t.Run("rejects dual definition/"+tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "providers.yaml"), []byte(catalogYAML), 0o600); err != nil {
				t.Fatal(err)
			}
			cfgFile := filepath.Join(dir, "config.yaml")
			if err := os.WriteFile(cfgFile, []byte(base+"providers_file: providers.yaml\n"+tc.inline), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := Load(cfgFile)
			if err == nil || !strings.Contains(err.Error(), "providers_file") || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want dual-definition error mentioning providers_file & %q, got %v", tc.want, err)
			}
		})
	}

	t.Run("CAPGATE_PROVIDERS_FILE overrides providers_file and replaces inline catalog", func(t *testing.T) {
		dir := t.TempDir()
		overrideFile := filepath.Join(dir, "providers.local.yaml")
		if err := os.WriteFile(overrideFile, []byte(catalogYAML), 0o600); err != nil {
			t.Fatal(err)
		}
		cfgFile := filepath.Join(dir, "config.yaml")
		inlineMain := base + `providers_file: missing-default.yaml
upstreams:
  - {id: inline-u, base_url: "http://localhost/v1", protocol: chat, max_concurrency: 1}
mcp_upstreams:
  - {id: inline-m, url: "https://inline.example/mcp"}
capabilities:
  - {name: inline-cap, kind: chat, candidates: [{upstream: inline-u, model: m}]}
`
		if err := os.WriteFile(cfgFile, []byte(inlineMain), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("CAPGATE_PROVIDERS_FILE", overrideFile)
		cfg, err := Load(cfgFile)
		if err != nil {
			t.Fatal(err)
		}
		if len(cfg.Upstreams) != 1 || cfg.Upstreams[0].ID != "u-ext" ||
			len(cfg.Capabilities) != 1 || cfg.Capabilities[0].Name != "ds-flash" ||
			len(cfg.MCPUpstreams) != 1 || cfg.MCPUpstreams[0].ID != "ext-mcp" {
			t.Fatalf("env override did not replace inline catalog: up=%+v cap=%+v mcp=%+v", cfg.Upstreams, cfg.Capabilities, cfg.MCPUpstreams)
		}
	})

	t.Run("empty CAPGATE_PROVIDERS_FILE falls back to single-file inline config", func(t *testing.T) {
		dir := t.TempDir()
		cfgFile := filepath.Join(dir, "config.yaml")
		inlineMain := base + `providers_file: nonexistent.yaml
upstreams:
  - {id: inline-u, base_url: "http://localhost/v1", protocol: chat, max_concurrency: 1}
capabilities:
  - {name: inline-cap, kind: chat, candidates: [{upstream: inline-u, model: m}]}
`
		if err := os.WriteFile(cfgFile, []byte(inlineMain), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("CAPGATE_PROVIDERS_FILE", "")
		cfg, err := Load(cfgFile)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.ProvidersFile != "" || len(cfg.Capabilities) != 1 || cfg.Capabilities[0].Name != "inline-cap" {
			t.Fatalf("unexpected fallback result: providers_file=%q caps=%+v", cfg.ProvidersFile, cfg.Capabilities)
		}
	})

	t.Run("strict decoding rejects unknown keys and float prices in providers file", func(t *testing.T) {
		dir := t.TempDir()
		cfgFile := filepath.Join(dir, "config.yaml")
		if err := os.WriteFile(cfgFile, []byte(base+"providers_file: providers.yaml\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name, body, want string
		}{
			{"unknown key", "listen: ':9090'\n", "listen"},
			{"float price", "upstreams:\n  - {id: u, base_url: 'http://localhost/v1', protocol: rerank, max_concurrency: 1}\ncapabilities:\n  - {name: r, kind: rerank, candidates: [{upstream: u, model: m}], price: {currency: CNY, per_call: 1.5}}\n", "per_call: expected an int64 integer"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if err := os.WriteFile(filepath.Join(dir, "providers.yaml"), []byte(tc.body), 0o600); err != nil {
					t.Fatal(err)
				}
				if _, err := Load(cfgFile); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("want error containing %q, got %v", tc.want, err)
				}
			})
		}
	})
}

func TestCapabilityMetadataValidation(t *testing.T) {
	seedTestAuthEnv(t)
	const prefix = `listen: ":8080"
database:
  url: postgres://localhost/db
` + testAuthYAML + `upstreams:
  - {id: u1, base_url: "http://localhost/v1", protocol: chat, max_concurrency: 1}
capabilities:
  - name: chat-meta
    kind: chat
    candidates: [{upstream: u1, model: m1}]
`
	t.Run("valid metadata", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "config.yaml")
		body := prefix + `    metadata:
      display_name: "Chat Meta"
      context_window: 131072
      max_output_tokens: 16384
      reasoning_levels: ["low", "medium", "high"]
`
		if err := os.WriteFile(file, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(file)
		if err != nil {
			t.Fatal(err)
		}
		m := cfg.Capabilities[0].Metadata
		if m == nil || m.DisplayName != "Chat Meta" || m.ContextWindow != 131072 || m.MaxOutputTokens != 16384 || len(m.ReasoningLevels) != 3 {
			t.Fatalf("unexpected metadata: %+v", m)
		}
	})

	for _, tc := range []struct {
		name, meta, want string
	}{
		{"negative context_window", "    metadata:\n      context_window: -1\n", "metadata.context_window"},
		{"negative max_output_tokens", "    metadata:\n      max_output_tokens: -1\n", "metadata.max_output_tokens"},
		{"empty reasoning level", "    metadata:\n      reasoning_levels: ['low', '']\n", "metadata.reasoning_levels[1]"},
		{"whitespace reasoning level", "    metadata:\n      reasoning_levels: ['very high']\n", "metadata.reasoning_levels[0]"},
		{"duplicate reasoning level", "    metadata:\n      reasoning_levels: ['low', 'low']\n", "duplicate"},
	} {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(file, []byte(prefix+tc.meta), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := Load(file); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want error containing %q, got %v", tc.want, err)
			}
		})
	}
}

func TestPoolConfigValidation(t *testing.T) {
	seedTestAuthEnv(t)
	const base = "listen: ':8080'\n" + testAuthYAML
	const dbURL = "database:\n  url: postgres://localhost/db\n"
	for _, tc := range []struct {
		name, body, want string
	}{
		{"db max_open 0", "database:\n  url: postgres://localhost/db\n  max_open_conns: 0\n", "database.max_open_conns"},
		{"db max_open >500", "database:\n  url: postgres://localhost/db\n  max_open_conns: 501\n", "database.max_open_conns"},
		{"db max_idle <0", "database:\n  url: postgres://localhost/db\n  max_idle_conns: -1\n", "database.max_idle_conns"},
		{"db max_idle >open", "database:\n  url: postgres://localhost/db\n  max_open_conns: 4\n  max_idle_conns: 5\n", "database.max_idle_conns"},
		{"db conn_max_lifetime <0", "database:\n  url: postgres://localhost/db\n  conn_max_lifetime: -1s\n", "database.conn_max_lifetime"},
		{"redis pool_size <0", dbURL + "redis:\n  pool_size: -1\n", "redis.pool_size"},
		{"redis pool_size >2048", dbURL + "redis:\n  pool_size: 2049\n", "redis.pool_size"},
		{"proxy idle 0", dbURL + "proxy:\n  max_idle_conns_per_host: 0\n", "proxy.max_idle_conns_per_host"},
		{"proxy idle >4096", dbURL + "proxy:\n  max_idle_conns_per_host: 4097\n", "proxy.max_idle_conns_per_host"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(file, []byte(base+tc.body), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := Load(file); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want error containing %q, got %v", tc.want, err)
			}
		})
	}
}
