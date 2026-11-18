package config

import (
	"github.com/tsukisic/gateway/internal/protocol"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoad(t *testing.T) {
	file := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(file, []byte("listen: ':8080'\ndatabase:\n  url: postgres://file:5432/db\nauth:\n  static_token: ''\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GW_DATABASE_URL", "postgres://env:5432/db")
	t.Setenv("GW_AUTH_STATIC_TOKEN", "local-test-token")
	cfg, err := Load(file)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Database.URL != "postgres://env:5432/db" || cfg.Auth.StaticToken != "local-test-token" {
		t.Fatalf("environment override missing")
	}
	for _, tc := range []struct{ key, value, field string }{{"GW_DATABASE_URL", "", "database.url"}, {"GW_LISTEN", "bad", "listen"}} {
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
		{"protocol", func(c *Config) { c.Upstreams[0].Protocol = "invalid" }, `upstreams[0].protocol: must be chat or responses`},
		{"duplicate upstream", func(c *Config) { c.Upstreams = append(c.Upstreams, c.Upstreams[0]) }, `upstreams[1].id: duplicate "up"`},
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
	for _, name := range []string{"chat", "responses"} {
		t.Run(name, func(t *testing.T) {
			c := Config{Upstreams: []Upstream{{ID: "up", BaseURL: "https://example.test/v1", Protocol: protocol.Protocol(name), APIKeyEnv: "KEY", MaxConcurrency: 1}}}
			if err := c.validateRoutes(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
