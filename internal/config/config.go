package config

import (
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/go-viper/mapstructure/v2"
	"github.com/spf13/viper"

	"github.com/tsukisic/gateway/internal/delegation"
	"github.com/tsukisic/gateway/internal/protocol"
)

// DevelopmentKBServiceToken is the internal service token deploy/docker-compose.yml
// falls back to when KB_SERVICE_TOKEN is unset. It is public, so the gateway
// refuses it once the door lock is enabled.
const DevelopmentKBServiceToken = "local-kb-development"

const (
	AuthSingleUser  = "single_user"
	AuthAPIKey      = "api_key"
	SettlementSync  = "sync"
	SettlementAsync = "async"
)

type SettlementConfig struct {
	Mode string `mapstructure:"mode"`
}

// EffectiveMode returns the configured settlement mode, defaulting to sync.
func (s SettlementConfig) EffectiveMode() string {
	if s.Mode == "" {
		return SettlementSync
	}
	return s.Mode
}

type KafkaConfig struct {
	Brokers          []string      `mapstructure:"brokers"`
	UsageTopic       string        `mapstructure:"usage_topic"`
	UsageDLQTopic    string        `mapstructure:"usage_dlq_topic"`
	EntitlementTopic string        `mapstructure:"entitlement_topic"`
	ProduceTimeout   time.Duration `mapstructure:"produce_timeout"`
	ClientID         string        `mapstructure:"client_id"`
}

// WithDefaults fills unset zero-valued KafkaConfig fields with production defaults.
func (k KafkaConfig) WithDefaults() KafkaConfig {
	if k.UsageTopic == "" {
		k.UsageTopic = "usage.v1"
	}
	if k.UsageDLQTopic == "" {
		k.UsageDLQTopic = "usage.v1.dlq"
	}
	if k.EntitlementTopic == "" {
		k.EntitlementTopic = "entitlement.v1"
	}
	if k.ProduceTimeout == 0 {
		k.ProduceTimeout = 5 * time.Second
	}
	if k.ClientID == "" {
		k.ClientID = "gateway"
	}
	return k
}

type WorkerConfig struct {
	RelayInterval     time.Duration `mapstructure:"relay_interval"`
	RelayBatchSize    int           `mapstructure:"relay_batch_size"`
	OutboxRetention   time.Duration `mapstructure:"outbox_retention"`
	SettleGroup       string        `mapstructure:"settle_group"`
	RollupGroup       string        `mapstructure:"rollup_group"`
	SettleBatchSize   int           `mapstructure:"settle_batch_size"`
	ReconcileInterval time.Duration `mapstructure:"reconcile_interval"`
	HealthListen      string        `mapstructure:"health_listen"`
	TopicPartitions   int32         `mapstructure:"topic_partitions"`
}

// WithDefaults fills unset zero-valued WorkerConfig fields with production defaults.
func (w WorkerConfig) WithDefaults() WorkerConfig {
	if w.RelayInterval == 0 {
		w.RelayInterval = 100 * time.Millisecond
	}
	if w.RelayBatchSize == 0 {
		w.RelayBatchSize = 200
	}
	if w.OutboxRetention == 0 {
		w.OutboxRetention = 168 * time.Hour
	}
	if w.SettleGroup == "" {
		w.SettleGroup = "gw-settler"
	}
	if w.RollupGroup == "" {
		w.RollupGroup = "gw-rollup"
	}
	if w.SettleBatchSize == 0 {
		w.SettleBatchSize = 200
	}
	if w.ReconcileInterval == 0 {
		w.ReconcileInterval = time.Minute
	}
	if w.TopicPartitions == 0 {
		w.TopicPartitions = 3
	}
	return w
}

type RedisConfig struct {
	URL                   string        `mapstructure:"url"`
	DialTimeout           time.Duration `mapstructure:"dial_timeout"`
	ReadTimeout           time.Duration `mapstructure:"read_timeout"`
	WriteTimeout          time.Duration `mapstructure:"write_timeout"`
	LeaseTTL              time.Duration `mapstructure:"lease_ttl"`
	RenewInterval         time.Duration `mapstructure:"renew_interval"`
	EntitlementL1TTL      time.Duration `mapstructure:"entitlement_l1_ttl"`
	EntitlementL1Size     int           `mapstructure:"entitlement_l1_size"`
	EntitlementL2TTL      time.Duration `mapstructure:"entitlement_l2_ttl"`
	NegativeKeyTTL        time.Duration `mapstructure:"negative_key_ttl"`
	NegativeKeyMaxEntries int           `mapstructure:"negative_key_max_entries"`
	PGFallbackTimeout     time.Duration `mapstructure:"pg_fallback_timeout"`
}

// WithDefaults fills unset zero-valued RedisConfig fields with production defaults.
func (r RedisConfig) WithDefaults() RedisConfig {
	if r.DialTimeout == 0 {
		r.DialTimeout = 2 * time.Second
	}
	if r.ReadTimeout == 0 {
		r.ReadTimeout = 2 * time.Second
	}
	if r.WriteTimeout == 0 {
		r.WriteTimeout = 2 * time.Second
	}
	if r.LeaseTTL == 0 {
		r.LeaseTTL = 30 * time.Second
	}
	if r.RenewInterval == 0 {
		r.RenewInterval = 10 * time.Second
	}
	if r.EntitlementL1TTL == 0 {
		r.EntitlementL1TTL = 30 * time.Second
	}
	if r.EntitlementL1Size == 0 {
		r.EntitlementL1Size = 4096
	}
	if r.EntitlementL2TTL == 0 {
		r.EntitlementL2TTL = 10 * time.Minute
	}
	if r.NegativeKeyTTL == 0 {
		r.NegativeKeyTTL = 60 * time.Second
	}
	if r.NegativeKeyMaxEntries == 0 {
		r.NegativeKeyMaxEntries = 10000
	}
	if r.PGFallbackTimeout == 0 {
		r.PGFallbackTimeout = 2 * time.Second
	}
	return r
}

type Config struct {
	Lifecycle struct {
		MaxRequestDuration time.Duration `mapstructure:"max_request_duration"`
		SweepInterval      time.Duration `mapstructure:"sweep_interval"`
		SweepGrace         time.Duration `mapstructure:"sweep_grace"`
		AdmittingTimeout   time.Duration `mapstructure:"admitting_timeout"`
		ReadinessWait      time.Duration `mapstructure:"readiness_wait"`
		DrainTimeout       time.Duration `mapstructure:"drain_timeout"`
	} `mapstructure:"lifecycle"`
	Redis        RedisConfig      `mapstructure:"redis"`
	Settlement   SettlementConfig `mapstructure:"settlement"`
	Kafka        KafkaConfig      `mapstructure:"kafka"`
	Worker       WorkerConfig     `mapstructure:"worker"`
	Upstreams    []Upstream       `mapstructure:"upstreams"`
	Capabilities []Capability     `mapstructure:"capabilities"`
	Listen       string           `mapstructure:"listen"`
	InstanceID   string           `mapstructure:"instance_id"`
	Database     struct {
		URL string `mapstructure:"url"`
	} `mapstructure:"database"`
	Auth struct {
		Mode              string `mapstructure:"mode"`
		AdminTokenEnv     string `mapstructure:"admin_token_env"`
		AdminToken        string `mapstructure:"-"`
		StaticToken       string `mapstructure:"static_token"`
		KBServiceTokenEnv string `mapstructure:"kb_service_token_env"`
		KBServiceToken    string `mapstructure:"-"`
		Delegation        struct {
			PrivateKeyEnv    string                       `mapstructure:"private_key_env"`
			KeyID            string                       `mapstructure:"key_id"`
			OldPublicKeysEnv string                       `mapstructure:"old_public_keys_env"`
			PrivateKey       ed25519.PrivateKey           `mapstructure:"-"`
			OldPublicKeys    map[string]ed25519.PublicKey `mapstructure:"-"`
		} `mapstructure:"delegation"`
	} `mapstructure:"auth"`
	KB struct {
		Address string `mapstructure:"address"`
	} `mapstructure:"kb"`
}

func Load(path string) (Config, error) {
	var cfg Config
	v := viper.New()
	v.SetConfigFile(path)
	v.SetDefault("auth.mode", AuthSingleUser)
	v.SetDefault("lifecycle.max_request_duration", "30m")
	v.SetDefault("lifecycle.sweep_interval", "1m")
	v.SetDefault("lifecycle.sweep_grace", "2m")
	v.SetDefault("lifecycle.admitting_timeout", "2m")
	v.SetDefault("lifecycle.readiness_wait", "5s")
	v.SetDefault("lifecycle.drain_timeout", "120s")
	v.SetDefault("redis.dial_timeout", "2s")
	v.SetDefault("redis.read_timeout", "2s")
	v.SetDefault("redis.write_timeout", "2s")
	v.SetDefault("redis.lease_ttl", "30s")
	v.SetDefault("redis.renew_interval", "10s")
	v.SetDefault("redis.entitlement_l1_ttl", "30s")
	v.SetDefault("redis.entitlement_l1_size", 4096)
	v.SetDefault("redis.entitlement_l2_ttl", "10m")
	v.SetDefault("redis.negative_key_ttl", "60s")
	v.SetDefault("redis.negative_key_max_entries", 10000)
	v.SetDefault("redis.pg_fallback_timeout", "2s")
	v.SetDefault("settlement.mode", SettlementSync)
	v.SetDefault("kafka.brokers", []string{})
	v.SetDefault("kafka.usage_topic", "usage.v1")
	v.SetDefault("kafka.usage_dlq_topic", "usage.v1.dlq")
	v.SetDefault("kafka.entitlement_topic", "entitlement.v1")
	v.SetDefault("kafka.produce_timeout", "5s")
	v.SetDefault("kafka.client_id", "gateway")
	v.SetDefault("worker.relay_interval", "100ms")
	v.SetDefault("worker.relay_batch_size", 200)
	v.SetDefault("worker.outbox_retention", "168h")
	v.SetDefault("worker.settle_group", "gw-settler")
	v.SetDefault("worker.rollup_group", "gw-rollup")
	v.SetDefault("worker.settle_batch_size", 200)
	v.SetDefault("worker.reconcile_interval", "1m")
	v.SetDefault("worker.health_listen", ":8081")
	v.SetDefault("worker.topic_partitions", 3)
	v.SetEnvPrefix("GW")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AllowEmptyEnv(true)
	for _, key := range []string{
		"listen", "instance_id", "database.url", "auth.static_token", "auth.mode", "auth.admin_token_env",
		"auth.delegation.private_key_env", "auth.delegation.key_id", "auth.delegation.old_public_keys_env",
		"kb.address",
		"redis.url", "redis.dial_timeout", "redis.read_timeout", "redis.write_timeout",
		"redis.lease_ttl", "redis.renew_interval",
		"redis.entitlement_l1_ttl", "redis.entitlement_l1_size", "redis.entitlement_l2_ttl",
		"redis.negative_key_ttl", "redis.negative_key_max_entries", "redis.pg_fallback_timeout",
		"settlement.mode",
		"kafka.brokers", "kafka.usage_topic", "kafka.usage_dlq_topic", "kafka.entitlement_topic",
		"kafka.produce_timeout", "kafka.client_id",
		"worker.relay_interval", "worker.relay_batch_size", "worker.outbox_retention",
		"worker.settle_group", "worker.rollup_group", "worker.settle_batch_size",
		"worker.reconcile_interval", "worker.health_listen", "worker.topic_partitions",
	} {
		if err := v.BindEnv(key); err != nil {
			return cfg, err
		}
	}
	if err := v.ReadInConfig(); err != nil {
		return cfg, fmt.Errorf("config: %w", err)
	}
	if err := v.UnmarshalExact(&cfg, func(decoder *mapstructure.DecoderConfig) {
		decoder.DecodeHook = mapstructure.ComposeDecodeHookFunc(decodePriceInput, decoder.DecodeHook)
	}); err != nil {
		return cfg, fmt.Errorf("config: %w", err)
	}
	cfg.Kafka.Brokers = normalizeBrokers(cfg.Kafka.Brokers)
	if err := cfg.validate(); err != nil {
		return cfg, err
	}
	if cfg.Auth.Mode != AuthSingleUser && cfg.Auth.Mode != AuthAPIKey {
		return cfg, fmt.Errorf("auth.mode: must be single_user or api_key")
	}
	if env := cfg.Auth.KBServiceTokenEnv; env != "" {
		cfg.Auth.KBServiceToken = os.Getenv(env)
		if cfg.Auth.KBServiceToken == "" {
			return cfg, fmt.Errorf("auth.kb_service_token_env: %q must name a non-empty environment variable", env)
		}
		if cfg.Auth.Mode == AuthSingleUser {
			if cfg.Auth.StaticToken != "" && cfg.Auth.KBServiceToken == DevelopmentKBServiceToken {
				return cfg, fmt.Errorf("auth.kb_service_token_env: set KB_SERVICE_TOKEN in the Compose environment when auth.static_token is enabled (or set %s when running directly)", env)
			}
			if cfg.Auth.KBServiceToken == cfg.Auth.StaticToken {
				return cfg, fmt.Errorf("auth.kb_service_token_env: token must differ from auth.static_token")
			}
		}
	}
	if cfg.Auth.Mode == AuthAPIKey {
		cfg.Auth.AdminToken = os.Getenv(cfg.Auth.AdminTokenEnv)
		if strings.TrimSpace(cfg.Auth.AdminToken) == "" {
			return cfg, fmt.Errorf("auth.admin_token_env: must name a non-empty environment variable in api_key mode")
		}
		if cfg.Auth.KBServiceToken == DevelopmentKBServiceToken {
			return cfg, fmt.Errorf("auth.kb_service_token_env: set KB_SERVICE_TOKEN in the Compose environment in api_key mode (or set %s when running directly)", cfg.Auth.KBServiceTokenEnv)
		}
		if cfg.Auth.AdminToken == cfg.Auth.KBServiceToken {
			return cfg, fmt.Errorf("auth.admin_token_env: token must differ from the KB service token")
		}
		if err := loadDelegationKeys(&cfg); err != nil {
			return cfg, err
		}
	}
	return cfg, nil
}

func loadDelegationKeys(cfg *Config) error {
	d := &cfg.Auth.Delegation
	if d.KeyID == "" || strings.TrimSpace(d.KeyID) != d.KeyID {
		return fmt.Errorf("auth.delegation.key_id: must be non-empty without surrounding whitespace in api_key mode")
	}
	if d.PrivateKeyEnv == "" {
		return fmt.Errorf("auth.delegation.private_key_env: must name a non-empty environment variable in api_key mode")
	}
	rawPrivate := os.Getenv(d.PrivateKeyEnv)
	if strings.TrimSpace(rawPrivate) == "" {
		return fmt.Errorf("auth.delegation.private_key_env: %q must name a non-empty environment variable", d.PrivateKeyEnv)
	}
	privateKey, err := delegation.ParsePrivateKey(rawPrivate)
	if err != nil {
		return fmt.Errorf("auth.delegation.private_key_env: %w", err)
	}
	d.PrivateKey = privateKey

	if d.OldPublicKeysEnv != "" {
		if rawOld := strings.TrimSpace(os.Getenv(d.OldPublicKeysEnv)); rawOld != "" {
			oldKeys, err := delegation.ParsePublicKeyMap(rawOld)
			if err != nil {
				return fmt.Errorf("auth.delegation.old_public_keys_env: %w", err)
			}
			if _, dup := oldKeys[d.KeyID]; dup {
				return fmt.Errorf("auth.delegation.old_public_keys_env: kid %q duplicates auth.delegation.key_id", d.KeyID)
			}
			d.OldPublicKeys = oldKeys
		}
	}
	return nil
}

func (c Config) validate() error {
	if c.InstanceID != "" && strings.ContainsAny(c.InstanceID, " \t\r\n") {
		return fmt.Errorf("instance_id: must not contain whitespace")
	}
	_, port, err := net.SplitHostPort(c.Listen)
	if err != nil {
		return fmt.Errorf("listen: expected host:port")
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("listen: port must be 1..65535")
	}
	u, err := url.Parse(c.Database.URL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		return fmt.Errorf("database.url: expected PostgreSQL URL")
	}
	if err := c.validateRoutes(); err != nil {
		return err
	}
	if address := c.KB.Address; address != "" {
		host, port, err := net.SplitHostPort(address)
		number, portErr := strconv.Atoi(port)
		if err != nil || host == "" || strings.ContainsAny(host, "/?#@ \t\r\n") || portErr != nil || number < 1 || number > 65535 {
			return fmt.Errorf("kb.address: expected host:port")
		}
		if c.Auth.KBServiceTokenEnv == "" {
			return fmt.Errorf("auth.kb_service_token_env: required when kb.address is set")
		}
	}
	if c.Lifecycle.MaxRequestDuration <= 0 || c.Lifecycle.MaxRequestDuration > 24*time.Hour {
		return fmt.Errorf("lifecycle.max_request_duration: must be positive and <=24h")
	}
	if c.Lifecycle.SweepInterval <= 0 || c.Lifecycle.SweepInterval > time.Hour {
		return fmt.Errorf("lifecycle.sweep_interval: must be positive and <=1h")
	}
	if c.Lifecycle.SweepGrace < 0 || c.Lifecycle.SweepGrace > time.Hour {
		return fmt.Errorf("lifecycle.sweep_grace: must be 0..1h")
	}
	if c.Lifecycle.AdmittingTimeout <= 0 || c.Lifecycle.AdmittingTimeout > time.Hour {
		return fmt.Errorf("lifecycle.admitting_timeout: must be positive and <=1h")
	}
	if c.Lifecycle.ReadinessWait < 0 || c.Lifecycle.ReadinessWait > time.Minute {
		return fmt.Errorf("lifecycle.readiness_wait: must be 0..1m")
	}
	if c.Lifecycle.DrainTimeout <= 0 || c.Lifecycle.DrainTimeout > time.Hour {
		return fmt.Errorf("lifecycle.drain_timeout: must be positive and <=1h")
	}
	if err := c.validateRedis(); err != nil {
		return err
	}
	if err := c.validateSettlement(); err != nil {
		return err
	}
	if err := c.validateKafka(); err != nil {
		return err
	}
	if err := c.validateWorker(); err != nil {
		return err
	}
	return nil
}

// EffectiveInstanceID returns the configured instance_id, or generates a unique
// "<hostname>-<rand>" identifier when unset so every gateway instance gets its
// own Kafka consumer group ("gw-" + instanceID) for entitlement.v1 broadcasts.
func (c Config) EffectiveInstanceID() string {
	if c.InstanceID != "" {
		return c.InstanceID
	}
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = "gw"
	}
	host = strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			return r
		}
		return '-'
	}, host)
	suffix := rand.Text()
	if len(suffix) > 8 {
		suffix = strings.ToLower(suffix[:8])
	}
	return host + "-" + suffix
}

func normalizeBrokers(brokers []string) []string {
	if len(brokers) == 1 && strings.TrimSpace(brokers[0]) == "" {
		return nil
	}
	out := make([]string, 0, len(brokers))
	for _, b := range brokers {
		out = append(out, strings.TrimSpace(b))
	}
	return out
}

func (c Config) validateSettlement() error {
	if c.Settlement.Mode != SettlementSync && c.Settlement.Mode != SettlementAsync {
		return fmt.Errorf("settlement.mode: must be sync or async")
	}
	return nil
}

func (c Config) validateKafka() error {
	k := c.Kafka
	for i, broker := range k.Brokers {
		host, portStr, err := net.SplitHostPort(broker)
		port, portErr := strconv.Atoi(portStr)
		if err != nil || host == "" || strings.ContainsAny(host, "/?#@ \t\r\n") || portErr != nil || port < 1 || port > 65535 {
			return fmt.Errorf("kafka.brokers[%d]: expected host:port", i)
		}
	}
	for _, field := range []struct{ name, value string }{
		{"kafka.usage_topic", k.UsageTopic},
		{"kafka.usage_dlq_topic", k.UsageDLQTopic},
		{"kafka.entitlement_topic", k.EntitlementTopic},
		{"kafka.client_id", k.ClientID},
	} {
		if field.value == "" || strings.ContainsAny(field.value, " \t\r\n") {
			return fmt.Errorf("%s: must be non-empty without whitespace", field.name)
		}
	}
	if k.ProduceTimeout <= 0 || k.ProduceTimeout > time.Minute {
		return fmt.Errorf("kafka.produce_timeout: must be positive and <=1m")
	}
	return nil
}

func (c Config) validateWorker() error {
	w := c.Worker
	if w.RelayInterval <= 0 || w.RelayInterval > time.Minute {
		return fmt.Errorf("worker.relay_interval: must be positive and <=1m")
	}
	if w.RelayBatchSize <= 0 || w.RelayBatchSize > 10_000 {
		return fmt.Errorf("worker.relay_batch_size: must be 1..10000")
	}
	if w.OutboxRetention < 0 || w.OutboxRetention > 365*24*time.Hour {
		return fmt.Errorf("worker.outbox_retention: must be 0..8760h")
	}
	for _, field := range []struct{ name, value string }{
		{"worker.settle_group", w.SettleGroup},
		{"worker.rollup_group", w.RollupGroup},
	} {
		if field.value == "" || strings.ContainsAny(field.value, " \t\r\n") {
			return fmt.Errorf("%s: must be non-empty without whitespace", field.name)
		}
	}
	if w.SettleBatchSize <= 0 || w.SettleBatchSize > 10_000 {
		return fmt.Errorf("worker.settle_batch_size: must be 1..10000")
	}
	if w.ReconcileInterval <= 0 || w.ReconcileInterval > time.Hour {
		return fmt.Errorf("worker.reconcile_interval: must be positive and <=1h")
	}
	if w.HealthListen != "" {
		_, port, err := net.SplitHostPort(w.HealthListen)
		if err != nil {
			return fmt.Errorf("worker.health_listen: expected host:port")
		}
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return fmt.Errorf("worker.health_listen: port must be 1..65535")
		}
	}
	if w.TopicPartitions <= 0 || w.TopicPartitions > 1024 {
		return fmt.Errorf("worker.topic_partitions: must be 1..1024")
	}
	return nil
}

func (c Config) validateRedis() error {
	r := c.Redis
	if r.URL != "" {
		u, err := url.Parse(r.URL)
		if err != nil || u.Hostname() == "" || (u.Scheme != "redis" && u.Scheme != "rediss") {
			return fmt.Errorf("redis.url: expected redis:// or rediss:// URL")
		}
		if portStr := u.Port(); portStr != "" {
			n, err := strconv.Atoi(portStr)
			if err != nil || n < 1 || n > 65535 {
				return fmt.Errorf("redis.url: port must be 1..65535")
			}
		}
	}
	if r.DialTimeout <= 0 || r.DialTimeout > time.Minute {
		return fmt.Errorf("redis.dial_timeout: must be positive and <=1m")
	}
	if r.ReadTimeout <= 0 || r.ReadTimeout > time.Minute {
		return fmt.Errorf("redis.read_timeout: must be positive and <=1m")
	}
	if r.WriteTimeout <= 0 || r.WriteTimeout > time.Minute {
		return fmt.Errorf("redis.write_timeout: must be positive and <=1m")
	}
	if r.LeaseTTL <= 0 || r.LeaseTTL > 10*time.Minute {
		return fmt.Errorf("redis.lease_ttl: must be positive and <=10m")
	}
	if r.RenewInterval <= 0 || r.RenewInterval >= r.LeaseTTL {
		return fmt.Errorf("redis.renew_interval: must be positive and < redis.lease_ttl")
	}
	if r.EntitlementL1TTL <= 0 || r.EntitlementL1TTL > time.Hour {
		return fmt.Errorf("redis.entitlement_l1_ttl: must be positive and <=1h")
	}
	if r.EntitlementL1Size <= 0 || r.EntitlementL1Size > 1_000_000 {
		return fmt.Errorf("redis.entitlement_l1_size: must be 1..1000000")
	}
	if r.EntitlementL2TTL <= 0 || r.EntitlementL2TTL > 24*time.Hour {
		return fmt.Errorf("redis.entitlement_l2_ttl: must be positive and <=24h")
	}
	if r.NegativeKeyTTL <= 0 || r.NegativeKeyTTL > time.Hour {
		return fmt.Errorf("redis.negative_key_ttl: must be positive and <=1h")
	}
	if r.NegativeKeyMaxEntries <= 0 || r.NegativeKeyMaxEntries > 10_000_000 {
		return fmt.Errorf("redis.negative_key_max_entries: must be 1..10000000")
	}
	if r.PGFallbackTimeout <= 0 || r.PGFallbackTimeout > time.Minute {
		return fmt.Errorf("redis.pg_fallback_timeout: must be positive and <=1m")
	}
	return nil
}

type Upstream struct {
	ID             string            `mapstructure:"id"`
	BaseURL        string            `mapstructure:"base_url"`
	Protocol       protocol.Protocol `mapstructure:"protocol"`
	APIKeyEnv      string            `mapstructure:"api_key_env"`
	MaxConcurrency int               `mapstructure:"max_concurrency"`
}
type Candidate struct {
	Upstream string `mapstructure:"upstream"`
	Model    string `mapstructure:"model"`
}
type Capability struct {
	Name       string         `mapstructure:"name"`
	Kind       CapabilityKind `mapstructure:"kind"`
	Candidates []Candidate    `mapstructure:"candidates"`
	Price      *PriceConfig   `mapstructure:"price"`
}

func (c Config) validateRoutes() error {
	upstreams := make(map[string]CapabilityKind)
	for i, u := range c.Upstreams {
		field := fmt.Sprintf("upstreams[%d]", i)
		parsed, err := url.Parse(u.BaseURL)
		if err != nil || parsed.Hostname() == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
			return fmt.Errorf("%s.base_url: expected HTTP URL without credentials, query or fragment", field)
		}
		if u.ID == "" {
			return fmt.Errorf("%s.id: required", field)
		}
		if _, exists := upstreams[u.ID]; exists {
			return fmt.Errorf("%s.id: duplicate %q", field, u.ID)
		}
		kind := KindForProtocol(u.Protocol)
		if kind == "" {
			return fmt.Errorf("%s.protocol: must be chat, responses, embedding or rerank", field)
		}
		if u.MaxConcurrency < 1 {
			return fmt.Errorf("%s.max_concurrency: must be positive", field)
		}
		upstreams[u.ID] = kind
	}
	names := make(map[string]bool)
	for i, cap := range c.Capabilities {
		field := fmt.Sprintf("capabilities[%d]", i)
		if cap.Name == "" {
			return fmt.Errorf("%s.name: required", field)
		}
		if names[cap.Name] {
			return fmt.Errorf("%s.name: duplicate %q", field, cap.Name)
		}
		if cap.Kind != CapabilityChat && cap.Kind != CapabilityEmbedding && cap.Kind != CapabilityRerank {
			return fmt.Errorf("%s.kind: must be chat, embedding or rerank", field)
		}
		if len(cap.Candidates) == 0 {
			return fmt.Errorf("%s.candidates: at least one candidate required", field)
		}
		if cap.Price != nil {
			if err := cap.Price.validate(); err != nil {
				return fmt.Errorf("%s.price: %w", field, err)
			}
		}
		names[cap.Name] = true
		for j, candidate := range cap.Candidates {
			kind, exists := upstreams[candidate.Upstream]
			if !exists {
				return fmt.Errorf("%s.candidates[%d].upstream: unknown upstream %q", field, j, candidate.Upstream)
			}
			if kind != cap.Kind {
				return fmt.Errorf("%s.candidates[%d].upstream: %q serves %s, capability kind is %s", field, j, candidate.Upstream, kind, cap.Kind)
			}
			if candidate.Model == "" {
				return fmt.Errorf("%s.candidates[%d].model: required", field, j)
			}
		}
	}
	return nil
}

type CapabilityKind string

const (
	CapabilityChat      CapabilityKind = "chat"
	CapabilityEmbedding CapabilityKind = "embedding"
	CapabilityRerank    CapabilityKind = "rerank"
)

func KindForProtocol(p protocol.Protocol) CapabilityKind {
	switch p {
	case protocol.ProtocolChat, protocol.ProtocolResponses:
		return CapabilityChat
	case protocol.ProtocolEmbedding:
		return CapabilityEmbedding
	case protocol.ProtocolRerank:
		return CapabilityRerank
	default:
		return ""
	}
}
