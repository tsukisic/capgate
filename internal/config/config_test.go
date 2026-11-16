package config

import (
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

func TestUnknownUpstream(t *testing.T) {
	c := Config{Listen: ":8080"}
	c.Database.URL = "postgres://localhost/db"
	c.Capabilities = []Capability{{Name: "chat", Kind: "chat", Candidates: []Candidate{{Upstream: "missing", Model: "model"}}}}
	if err := c.validate(); err == nil || !strings.Contains(err.Error(), "unknown upstream") {
		t.Fatalf("got %v", err)
	}
}
