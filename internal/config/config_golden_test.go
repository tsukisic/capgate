package config

import (
	"crypto/ed25519"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/protocol"
)

func unsetGWEnv(t *testing.T) {
	t.Helper()
	for _, kv := range os.Environ() {
		k, _, ok := strings.Cut(kv, "=")
		if ok && strings.HasPrefix(k, "CAPGATE_") {
			// Register automatic restoration with testing.T before unsetting.
			t.Setenv(k, "")
			if err := os.Unsetenv(k); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func defaultExpectedConfig(listen, dbURL string, priv ed25519.PrivateKey) Config {
	var want Config
	want.Listen = listen
	want.Database.URL = dbURL
	want.Database.MaxOpenConns = 10
	want.Database.MaxIdleConns = 5
	want.Auth.AdminTokenEnv = "TEST_ADMIN_TOKEN"
	want.Auth.AdminToken = "management-only"
	want.Auth.Delegation.KeyID = "k1"
	want.Auth.Delegation.PrivateKeyEnv = "TEST_DELEGATION_PRIV"
	want.Auth.Delegation.PrivateKey = priv
	want.Lifecycle.MaxRequestDuration = 30 * time.Minute
	want.Lifecycle.SweepInterval = time.Minute
	want.Lifecycle.SweepGrace = 2 * time.Minute
	want.Lifecycle.AdmittingTimeout = 2 * time.Minute
	want.Lifecycle.ReadinessWait = 5 * time.Second
	want.Lifecycle.DrainTimeout = 120 * time.Second
	want.Proxy = ProxyConfig{}.WithDefaults()
	want.Redis = RedisConfig{}.WithDefaults()
	want.Kafka = KafkaConfig{Brokers: []string{}}.WithDefaults()
	want.Worker = WorkerConfig{HealthListen: ":8081"}.WithDefaults()
	return want
}

func TestLoadGoldenMatrix(t *testing.T) {
	unsetGWEnv(t)
	priv, _ := seedTestAuthEnv(t)

	writeYAML := func(t *testing.T, body string) string {
		t.Helper()
		file := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(file, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		return file
	}

	t.Run("minimal_yaml_defaults", func(t *testing.T) {
		file := writeYAML(t, "listen: ':8080'\ndatabase:\n  url: postgres://localhost:5432/gw\n"+testAuthYAML)
		got, err := Load(file)
		if err != nil {
			t.Fatal(err)
		}
		want := defaultExpectedConfig(":8080", "postgres://localhost:5432/gw", priv)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("Load() mismatch:\n got: %#v\nwant: %#v", got, want)
		}
	})

	t.Run("explicit_zero_allowed_fields", func(t *testing.T) {
		yaml := `
listen: ":8080"
database:
  url: postgres://localhost:5432/gw
  max_idle_conns: 0
  conn_max_lifetime: 0s
` + testAuthYAML + `lifecycle:
  sweep_grace: 0s
  readiness_wait: 0s
worker:
  outbox_retention: 0s
  health_listen: ""
upstreams:
  - id: up-chat
    base_url: "https://upstream.example/v1"
    protocol: chat
    max_concurrency: 4
capabilities:
  - name: chat-main
    kind: chat
    candidates:
      - upstream: up-chat
        model: gpt-test
    price:
      currency: USD
      input_per_mtok: 0
      cached_input_per_mtok: 0
      output_per_mtok: 100
`
		file := writeYAML(t, yaml)
		got, err := Load(file)
		if err != nil {
			t.Fatal(err)
		}
		want := defaultExpectedConfig(":8080", "postgres://localhost:5432/gw", priv)
		want.Database.MaxIdleConns = 0
		want.Lifecycle.SweepGrace = 0
		want.Lifecycle.ReadinessWait = 0
		want.Worker.OutboxRetention = 0
		want.Worker.HealthListen = ""
		want.Upstreams = []Upstream{{
			ID:             "up-chat",
			BaseURL:        "https://upstream.example/v1",
			Protocol:       protocol.ProtocolChat,
			MaxConcurrency: 4,
		}}
		zero := int64(0)
		hundred := int64(100)
		want.Capabilities = []Capability{{
			Name:       "chat-main",
			Kind:       CapabilityChat,
			Candidates: []Candidate{{Upstream: "up-chat", Model: "gpt-test"}},
			Price: &PriceConfig{
				Currency:           "USD",
				InputPerMTok:       &zero,
				CachedInputPerMTok: &zero,
				OutputPerMTok:      &hundred,
			},
		}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("Load() explicit-zero mismatch:\n got: %#v\nwant: %#v", got, want)
		}
	})

	t.Run("empty_env_overrides_file_values", func(t *testing.T) {
		yaml := `
listen: ":8080"
instance_id: file-inst
database:
  url: postgres://localhost:5432/gw
` + testAuthYAML + `  kb_service_token_env: GOLDEN_KB_TOKEN
kb:
  address: kb.internal:50051
redis:
  url: redis://localhost:6379/0
kafka:
  brokers:
    - kafka-1:9092
worker:
  health_listen: ":9091"
`
		file := writeYAML(t, yaml)
		t.Setenv("GOLDEN_KB_TOKEN", "kb-secret-token")
		t.Setenv("CAPGATE_INSTANCE_ID", "")
		t.Setenv("CAPGATE_KB_ADDRESS", "")
		t.Setenv("CAPGATE_REDIS_URL", "")
		t.Setenv("CAPGATE_KAFKA_BROKERS", "")
		t.Setenv("CAPGATE_WORKER_HEALTH_LISTEN", "")

		got, err := Load(file)
		if err != nil {
			t.Fatal(err)
		}
		want := defaultExpectedConfig(":8080", "postgres://localhost:5432/gw", priv)
		want.Auth.KBServiceTokenEnv = "GOLDEN_KB_TOKEN"
		want.Auth.KBServiceToken = "kb-secret-token"
		want.Worker.HealthListen = ""
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("Load() empty-env mismatch:\n got: %#v\nwant: %#v", got, want)
		}
	})

	t.Run("full_env_override_matrix", func(t *testing.T) {
		yaml := `
listen: ":8080"
database:
  url: postgres://file:5432/gw
` + testAuthYAML + `  kb_service_token_env: GOLDEN_KB_TOKEN
lifecycle:
  max_request_duration: 15m
  sweep_interval: 30s
  sweep_grace: 1m
  admitting_timeout: 45s
  readiness_wait: 3s
  drain_timeout: 60s
`
		file := writeYAML(t, yaml)
		t.Setenv("GOLDEN_KB_TOKEN", "kb-secret-token")
		t.Setenv("CAPGATE_LISTEN", "127.0.0.1:18080")
		t.Setenv("CAPGATE_INSTANCE_ID", "gw-node-1")
		t.Setenv("CAPGATE_DATABASE_URL", "postgresql://env-db:5433/capgate")
		t.Setenv("CAPGATE_DATABASE_MAX_OPEN_CONNS", "24")
		t.Setenv("CAPGATE_DATABASE_MAX_IDLE_CONNS", "12")
		t.Setenv("CAPGATE_DATABASE_CONN_MAX_LIFETIME", "30m")
		t.Setenv("CAPGATE_KB_ADDRESS", "kb.svc:50051")
		// Unbound lifecycle env vars must NOT override YAML values.
		t.Setenv("CAPGATE_LIFECYCLE_MAX_REQUEST_DURATION", "1s")
		t.Setenv("CAPGATE_LIFECYCLE_SWEEP_INTERVAL", "1s")
		t.Setenv("CAPGATE_LIFECYCLE_DRAIN_TIMEOUT", "1s")
		// Proxy override
		t.Setenv("CAPGATE_PROXY_FIRST_OUTPUT_TIMEOUT", "30s")
		t.Setenv("CAPGATE_PROXY_MAX_IDLE_CONNS_PER_HOST", "256")
		// MCP override
		t.Setenv("CAPGATE_MCP_ON_DEMAND_THRESHOLD", "25")
		// Redis overrides
		t.Setenv("CAPGATE_REDIS_URL", "rediss://redis.prod:6380/2")
		t.Setenv("CAPGATE_REDIS_POOL_SIZE", "64")
		t.Setenv("CAPGATE_REDIS_DIAL_TIMEOUT", "3s")
		t.Setenv("CAPGATE_REDIS_READ_TIMEOUT", "4s")
		t.Setenv("CAPGATE_REDIS_WRITE_TIMEOUT", "5s")
		t.Setenv("CAPGATE_REDIS_LEASE_TTL", "45s")
		t.Setenv("CAPGATE_REDIS_RENEW_INTERVAL", "15s")
		t.Setenv("CAPGATE_REDIS_ENTITLEMENT_L1_TTL", "20s")
		t.Setenv("CAPGATE_REDIS_ENTITLEMENT_L1_SIZE", "2048")
		t.Setenv("CAPGATE_REDIS_ENTITLEMENT_L2_TTL", "5m")
		t.Setenv("CAPGATE_REDIS_NEGATIVE_KEY_TTL", "30s")
		t.Setenv("CAPGATE_REDIS_NEGATIVE_KEY_MAX_ENTRIES", "500")
		t.Setenv("CAPGATE_REDIS_PG_FALLBACK_TIMEOUT", "3s")
		// Kafka + Worker overrides
		t.Setenv("CAPGATE_KAFKA_BROKERS", "k1:9092, k2:9092")
		t.Setenv("CAPGATE_KAFKA_USAGE_TOPIC", "u.v2")
		t.Setenv("CAPGATE_KAFKA_ENTITLEMENT_TOPIC", "e.v2")
		t.Setenv("CAPGATE_KAFKA_PRODUCE_TIMEOUT", "7s")
		t.Setenv("CAPGATE_KAFKA_CLIENT_ID", "gw-custom")
		t.Setenv("CAPGATE_WORKER_RELAY_INTERVAL", "200ms")
		t.Setenv("CAPGATE_WORKER_RELAY_BATCH_SIZE", "150")
		t.Setenv("CAPGATE_WORKER_OUTBOX_RETENTION", "48h")
		t.Setenv("CAPGATE_WORKER_SETTLE_GROUP", "settler-v2")
		t.Setenv("CAPGATE_WORKER_ROLLUP_GROUP", "rollup-v2")
		t.Setenv("CAPGATE_WORKER_SETTLE_BATCH_SIZE", "120")
		t.Setenv("CAPGATE_WORKER_HEALTH_LISTEN", "127.0.0.1:18081")
		t.Setenv("CAPGATE_WORKER_TOPIC_PARTITIONS", "6")

		got, err := Load(file)
		if err != nil {
			t.Fatal(err)
		}
		var want Config
		want.Listen = "127.0.0.1:18080"
		want.InstanceID = "gw-node-1"
		want.Database.URL = "postgresql://env-db:5433/capgate"
		want.Database.MaxOpenConns = 24
		want.Database.MaxIdleConns = 12
		want.Database.ConnMaxLifetime = 30 * time.Minute
		want.Auth.AdminTokenEnv = "TEST_ADMIN_TOKEN"
		want.Auth.AdminToken = "management-only"
		want.Auth.Delegation.KeyID = "k1"
		want.Auth.Delegation.PrivateKeyEnv = "TEST_DELEGATION_PRIV"
		want.Auth.Delegation.PrivateKey = priv
		want.Auth.KBServiceTokenEnv = "GOLDEN_KB_TOKEN"
		want.Auth.KBServiceToken = "kb-secret-token"
		want.KB.Address = "kb.svc:50051"
		want.Lifecycle.MaxRequestDuration = 15 * time.Minute
		want.Lifecycle.SweepInterval = 30 * time.Second
		want.Lifecycle.SweepGrace = time.Minute
		want.Lifecycle.AdmittingTimeout = 45 * time.Second
		want.Lifecycle.ReadinessWait = 3 * time.Second
		want.Lifecycle.DrainTimeout = 60 * time.Second
		want.Proxy = ProxyConfig{FirstOutputTimeout: 30 * time.Second, MaxIdleConnsPerHost: 256}
		want.MCP = MCPConfig{OnDemandThreshold: new(25)}
		want.Redis = RedisConfig{
			URL:                   "rediss://redis.prod:6380/2",
			PoolSize:              64,
			DialTimeout:           3 * time.Second,
			ReadTimeout:           4 * time.Second,
			WriteTimeout:          5 * time.Second,
			LeaseTTL:              45 * time.Second,
			RenewInterval:         15 * time.Second,
			EntitlementL1TTL:      20 * time.Second,
			EntitlementL1Size:     2048,
			EntitlementL2TTL:      5 * time.Minute,
			NegativeKeyTTL:        30 * time.Second,
			NegativeKeyMaxEntries: 500,
			PGFallbackTimeout:     3 * time.Second,
		}
		want.Kafka = KafkaConfig{
			Brokers:          []string{"k1:9092", "k2:9092"},
			UsageTopic:       "u.v2",
			EntitlementTopic: "e.v2",
			ProduceTimeout:   7 * time.Second,
			ClientID:         "gw-custom",
		}
		want.Worker = WorkerConfig{
			RelayInterval:   200 * time.Millisecond,
			RelayBatchSize:  150,
			OutboxRetention: 48 * time.Hour,
			SettleGroup:     "settler-v2",
			RollupGroup:     "rollup-v2",
			SettleBatchSize: 120,
			HealthListen:    "127.0.0.1:18081",
			TopicPartitions: 6,
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("Load() full-env mismatch:\n got: %#v\nwant: %#v", got, want)
		}
	})
}
