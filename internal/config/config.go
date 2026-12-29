package config

import (
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-viper/mapstructure/v2"
	"github.com/spf13/viper"

	"github.com/tsukisic/capgate/internal/delegation"
	"github.com/tsukisic/capgate/internal/protocol"
)

// DevelopmentKBServiceToken is the internal service token deploy/docker-compose.yml
// falls back to when KB_SERVICE_TOKEN is unset. It is public, so the gateway
// refuses it once the door lock is enabled.
const DevelopmentKBServiceToken = "local-kb-development"

const (
	RouteOrdered  = "ordered"
	RouteWeighted = "weighted"

	AffinityAuto       = "auto"
	AffinitySession    = "session"
	AffinityWithinTurn = "within_turn"
	AffinityOff        = "off"

	DefaultMCPTimeout           = 30 * time.Second
	MaxMCPTimeout               = 5 * time.Minute
	DefaultMCPMaxResponseBytes  = 2 * 1024 * 1024
	MaxMCPMaxResponseBytes      = 32 * 1024 * 1024
	DefaultMCPCatalogTTL        = 5 * time.Minute
	MaxMCPCatalogTTL            = 24 * time.Hour
	DefaultMCPOnDemandThreshold = 10
	MaxMCPOnDemandThreshold     = 10000
)

var mcpUpstreamIDPattern = regexp.MustCompile(`^[a-z0-9_-]+$`)

type MCPConfig struct {
	OnDemandThreshold *int `mapstructure:"on_demand_threshold"`
}

// EffectiveOnDemandThreshold returns the remote tool count above which tools/list
// switches to on-demand deferred exposure (defaults to 10; 0 disables auto-deferral).
func (m MCPConfig) EffectiveOnDemandThreshold() int {
	if m.OnDemandThreshold == nil {
		return DefaultMCPOnDemandThreshold
	}
	return *m.OnDemandThreshold
}

type MCPUpstream struct {
	ID               string        `mapstructure:"id"`
	URL              string        `mapstructure:"url"`
	APIKeyEnv        string        `mapstructure:"api_key_env"`
	Timeout          time.Duration `mapstructure:"timeout"`
	MaxResponseBytes int64         `mapstructure:"max_response_bytes"`
	CatalogTTL       time.Duration `mapstructure:"catalog_ttl"`
	Price            *PriceConfig  `mapstructure:"price"`
}

// WithDefaults fills unset zero-valued MCPUpstream fields with production defaults.
func (u MCPUpstream) WithDefaults() MCPUpstream {
	if u.Timeout == 0 {
		u.Timeout = DefaultMCPTimeout
	}
	if u.MaxResponseBytes == 0 {
		u.MaxResponseBytes = DefaultMCPMaxResponseBytes
	}
	if u.CatalogTTL == 0 {
		u.CatalogTTL = DefaultMCPCatalogTTL
	}
	return u
}

type KafkaConfig struct {
	Brokers          []string      `mapstructure:"brokers"`
	UsageTopic       string        `mapstructure:"usage_topic"`
	EntitlementTopic string        `mapstructure:"entitlement_topic"`
	ProduceTimeout   time.Duration `mapstructure:"produce_timeout"`
	ClientID         string        `mapstructure:"client_id"`
}

// WithDefaults fills unset zero-valued KafkaConfig fields with production defaults.
func (k KafkaConfig) WithDefaults() KafkaConfig {
	if k.UsageTopic == "" {
		k.UsageTopic = "usage.v1"
	}
	if k.EntitlementTopic == "" {
		k.EntitlementTopic = "entitlement.v1"
	}
	if k.ProduceTimeout == 0 {
		k.ProduceTimeout = 5 * time.Second
	}
	if k.ClientID == "" {
		k.ClientID = "capgate"
	}
	return k
}

type WorkerConfig struct {
	RelayInterval   time.Duration `mapstructure:"relay_interval"`
	RelayBatchSize  int           `mapstructure:"relay_batch_size"`
	OutboxRetention time.Duration `mapstructure:"outbox_retention"`
	SettleGroup     string        `mapstructure:"settle_group"`
	RollupGroup     string        `mapstructure:"rollup_group"`
	SettleBatchSize int           `mapstructure:"settle_batch_size"`
	HealthListen    string        `mapstructure:"health_listen"`
	TopicPartitions int32         `mapstructure:"topic_partitions"`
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
		w.SettleGroup = "capgate-settler"
	}
	if w.RollupGroup == "" {
		w.RollupGroup = "capgate-rollup"
	}
	if w.SettleBatchSize == 0 {
		w.SettleBatchSize = 200
	}
	if w.TopicPartitions == 0 {
		w.TopicPartitions = 3
	}
	return w
}

type RedisConfig struct {
	URL                   string        `mapstructure:"url"`
	PoolSize              int           `mapstructure:"pool_size"`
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

type ProxyConfig struct {
	FirstOutputTimeout  time.Duration `mapstructure:"first_output_timeout"`
	MaxIdleConnsPerHost int           `mapstructure:"max_idle_conns_per_host"`
}

// AdmissionConfig configures the in-process per-consumer RPM fast reject.
// Zero RPM disables the limiter.
type AdmissionConfig struct {
	RPM      int `mapstructure:"rpm"`
	RPMBurst int `mapstructure:"rpm_burst"`
}

// WithDefaults fills unset zero-valued ProxyConfig fields with production defaults.
func (p ProxyConfig) WithDefaults() ProxyConfig {
	if p.FirstOutputTimeout == 0 {
		p.FirstOutputTimeout = 45 * time.Second
	}
	if p.MaxIdleConnsPerHost == 0 {
		p.MaxIdleConnsPerHost = 128
	}
	return p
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
	Proxy         ProxyConfig     `mapstructure:"proxy"`
	Admission     AdmissionConfig `mapstructure:"admission"`
	Redis         RedisConfig     `mapstructure:"redis"`
	Kafka         KafkaConfig     `mapstructure:"kafka"`
	Worker        WorkerConfig    `mapstructure:"worker"`
	Upstreams     []Upstream      `mapstructure:"upstreams"`
	Capabilities  []Capability    `mapstructure:"capabilities"`
	MCPUpstreams  []MCPUpstream   `mapstructure:"mcp_upstreams"`
	MCP           MCPConfig       `mapstructure:"mcp"`
	ProvidersFile string          `mapstructure:"providers_file"`
	Listen        string          `mapstructure:"listen"`
	InstanceID    string          `mapstructure:"instance_id"`
	Database      struct {
		URL             string        `mapstructure:"url"`
		MaxOpenConns    int           `mapstructure:"max_open_conns"`
		MaxIdleConns    int           `mapstructure:"max_idle_conns"`
		ConnMaxLifetime time.Duration `mapstructure:"conn_max_lifetime"`
	} `mapstructure:"database"`
	Auth struct {
		AdminTokenEnv     string `mapstructure:"admin_token_env"`
		AdminToken        string `mapstructure:"-"`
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
	proxyDefaults := ProxyConfig{}.WithDefaults()
	redisDefaults := RedisConfig{}.WithDefaults()
	kafkaDefaults := KafkaConfig{}.WithDefaults()
	workerDefaults := WorkerConfig{}.WithDefaults()
	for key, val := range map[string]any{
		"database.max_open_conns":        10,
		"database.max_idle_conns":        5,
		"database.conn_max_lifetime":     time.Duration(0),
		"lifecycle.max_request_duration": "30m",
		"lifecycle.sweep_interval":       "1m",
		"lifecycle.sweep_grace":          "2m",
		"lifecycle.admitting_timeout":    "2m",
		"lifecycle.readiness_wait":       "5s",
		"lifecycle.drain_timeout":        "120s",
		"proxy.first_output_timeout":     proxyDefaults.FirstOutputTimeout,
		"proxy.max_idle_conns_per_host":  proxyDefaults.MaxIdleConnsPerHost,
		"admission.rpm":                  0,
		"admission.rpm_burst":            0,
		"redis.pool_size":                redisDefaults.PoolSize,
		"redis.dial_timeout":             redisDefaults.DialTimeout,
		"redis.read_timeout":             redisDefaults.ReadTimeout,
		"redis.write_timeout":            redisDefaults.WriteTimeout,
		"redis.lease_ttl":                redisDefaults.LeaseTTL,
		"redis.renew_interval":           redisDefaults.RenewInterval,
		"redis.entitlement_l1_ttl":       redisDefaults.EntitlementL1TTL,
		"redis.entitlement_l1_size":      redisDefaults.EntitlementL1Size,
		"redis.entitlement_l2_ttl":       redisDefaults.EntitlementL2TTL,
		"redis.negative_key_ttl":         redisDefaults.NegativeKeyTTL,
		"redis.negative_key_max_entries": redisDefaults.NegativeKeyMaxEntries,
		"redis.pg_fallback_timeout":      redisDefaults.PGFallbackTimeout,
		"kafka.brokers":                  []string{},
		"kafka.usage_topic":              kafkaDefaults.UsageTopic,
		"kafka.entitlement_topic":        kafkaDefaults.EntitlementTopic,
		"kafka.produce_timeout":          kafkaDefaults.ProduceTimeout,
		"kafka.client_id":                kafkaDefaults.ClientID,
		"worker.relay_interval":          workerDefaults.RelayInterval,
		"worker.relay_batch_size":        workerDefaults.RelayBatchSize,
		"worker.outbox_retention":        workerDefaults.OutboxRetention,
		"worker.settle_group":            workerDefaults.SettleGroup,
		"worker.rollup_group":            workerDefaults.RollupGroup,
		"worker.settle_batch_size":       workerDefaults.SettleBatchSize,
		"worker.health_listen":           ":8081",
		"worker.topic_partitions":        workerDefaults.TopicPartitions,
	} {
		v.SetDefault(key, val)
	}
	v.SetEnvPrefix("CAPGATE")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AllowEmptyEnv(true)
	for _, key := range []string{
		"listen", "instance_id", "providers_file",
		"database.url", "database.max_open_conns", "database.max_idle_conns", "database.conn_max_lifetime",
		"auth.admin_token_env",
		"auth.delegation.private_key_env", "auth.delegation.key_id", "auth.delegation.old_public_keys_env",
		"kb.address",
		"mcp.on_demand_threshold",
		"proxy.first_output_timeout", "proxy.max_idle_conns_per_host",
		"admission.rpm", "admission.rpm_burst",
		"redis.url", "redis.pool_size", "redis.dial_timeout", "redis.read_timeout", "redis.write_timeout",
		"redis.lease_ttl", "redis.renew_interval",
		"redis.entitlement_l1_ttl", "redis.entitlement_l1_size", "redis.entitlement_l2_ttl",
		"redis.negative_key_ttl", "redis.negative_key_max_entries", "redis.pg_fallback_timeout",
		"kafka.brokers", "kafka.usage_topic", "kafka.entitlement_topic",
		"kafka.produce_timeout", "kafka.client_id",
		"worker.relay_interval", "worker.relay_batch_size", "worker.outbox_retention",
		"worker.settle_group", "worker.rollup_group", "worker.settle_batch_size",
		"worker.health_listen", "worker.topic_partitions",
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
	if err := loadCatalogOverrides(path, v, &cfg); err != nil {
		return cfg, err
	}
	cfg.Kafka.Brokers = normalizeBrokers(cfg.Kafka.Brokers)
	if err := cfg.validate(); err != nil {
		return cfg, err
	}
	for i := range cfg.MCPUpstreams {
		cfg.MCPUpstreams[i] = cfg.MCPUpstreams[i].WithDefaults()
	}
	if env := cfg.Auth.KBServiceTokenEnv; env != "" {
		cfg.Auth.KBServiceToken = os.Getenv(env)
		if cfg.Auth.KBServiceToken == "" {
			return cfg, fmt.Errorf("auth.kb_service_token_env: %q must name a non-empty environment variable", env)
		}
		if cfg.Auth.KBServiceToken == DevelopmentKBServiceToken {
			return cfg, fmt.Errorf("auth.kb_service_token_env: set KB_SERVICE_TOKEN in the Compose environment (or set %s when running directly)", env)
		}
	}
	cfg.Auth.AdminToken = os.Getenv(cfg.Auth.AdminTokenEnv)
	if strings.TrimSpace(cfg.Auth.AdminToken) == "" {
		return cfg, fmt.Errorf("auth.admin_token_env: must name a non-empty environment variable")
	}
	if cfg.Auth.AdminToken == cfg.Auth.KBServiceToken {
		return cfg, fmt.Errorf("auth.admin_token_env: token must differ from the KB service token")
	}
	if err := loadDelegationKeys(&cfg); err != nil {
		return cfg, err
	}
	return cfg, nil
}

type providerCatalog struct {
	Upstreams    []Upstream    `mapstructure:"upstreams"`
	MCPUpstreams []MCPUpstream `mapstructure:"mcp_upstreams"`
	Capabilities []Capability  `mapstructure:"capabilities"`
}

func resolveRelativePath(baseConfigPath, target string) string {
	if filepath.IsAbs(target) {
		return target
	}
	return filepath.Join(filepath.Dir(baseConfigPath), target)
}

func loadProvidersFile(path string) (providerCatalog, error) {
	var cat providerCatalog
	pv := viper.New()
	pv.SetConfigFile(path)
	if err := pv.ReadInConfig(); err != nil {
		return cat, fmt.Errorf("providers_file %q: %w", path, err)
	}
	if err := pv.UnmarshalExact(&cat, func(decoder *mapstructure.DecoderConfig) {
		decoder.DecodeHook = mapstructure.ComposeDecodeHookFunc(decodePriceInput, decoder.DecodeHook)
	}); err != nil {
		return cat, fmt.Errorf("providers_file %q: %w", path, err)
	}
	return cat, nil
}

func loadCatalogOverrides(configPath string, v *viper.Viper, cfg *Config) error {
	envProvidersFile := os.Getenv("CAPGATE_PROVIDERS_FILE")
	switch {
	case envProvidersFile != "":
		if strings.TrimSpace(envProvidersFile) == "" {
			return fmt.Errorf("providers_file: must not be whitespace-only")
		}
		cat, err := loadProvidersFile(resolveRelativePath(configPath, envProvidersFile))
		if err != nil {
			return err
		}
		cfg.Upstreams = cat.Upstreams
		cfg.MCPUpstreams = cat.MCPUpstreams
		cfg.Capabilities = cat.Capabilities
	case cfg.ProvidersFile != "":
		if strings.TrimSpace(cfg.ProvidersFile) == "" {
			return fmt.Errorf("providers_file: must not be whitespace-only")
		}
		var inline []string
		for _, key := range []string{"upstreams", "mcp_upstreams", "capabilities"} {
			if v.InConfig(key) {
				inline = append(inline, key)
			}
		}
		if len(inline) > 0 {
			return fmt.Errorf("providers_file: cannot also define inline %s in %s", strings.Join(inline, ", "), configPath)
		}
		cat, err := loadProvidersFile(resolveRelativePath(configPath, cfg.ProvidersFile))
		if err != nil {
			return err
		}
		cfg.Upstreams = cat.Upstreams
		cfg.MCPUpstreams = cat.MCPUpstreams
		cfg.Capabilities = cat.Capabilities
	}
	return nil
}

func loadDelegationKeys(cfg *Config) error {
	d := &cfg.Auth.Delegation
	if d.KeyID == "" || strings.TrimSpace(d.KeyID) != d.KeyID {
		return fmt.Errorf("auth.delegation.key_id: must be non-empty without surrounding whitespace")
	}
	if d.PrivateKeyEnv == "" {
		return fmt.Errorf("auth.delegation.private_key_env: must name a non-empty environment variable")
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

func checkListenAddr(field, addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%s: expected host:port", field)
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("%s: port must be 1..65535", field)
	}
	return nil
}

func checkHostPort(field, addr string) error {
	host, port, err := net.SplitHostPort(addr)
	n, portErr := strconv.Atoi(port)
	if err != nil || host == "" || strings.ContainsAny(host, "/?#@ \t\r\n") || portErr != nil || n < 1 || n > 65535 {
		return fmt.Errorf("%s: expected host:port", field)
	}
	return nil
}

func checkNoWhitespace(fields ...struct{ name, value string }) error {
	for _, f := range fields {
		if f.value == "" || strings.ContainsAny(f.value, " \t\r\n") {
			return fmt.Errorf("%s: must be non-empty without whitespace", f.name)
		}
	}
	return nil
}

type durationRule struct {
	field      string
	val, maxD  time.Duration
	allowZero  bool
	boundLabel string
}

func checkDurations(rules ...durationRule) error {
	for _, r := range rules {
		if r.allowZero {
			if r.val < 0 || r.val > r.maxD {
				return fmt.Errorf("%s: must be 0..%s", r.field, r.boundLabel)
			}
		} else if r.val <= 0 || r.val > r.maxD {
			return fmt.Errorf("%s: must be positive and <=%s", r.field, r.boundLabel)
		}
	}
	return nil
}

type intRangeRule struct {
	field      string
	val, limit int
}

func checkPositiveInts(rules ...intRangeRule) error {
	for _, r := range rules {
		if r.val <= 0 || r.val > r.limit {
			return fmt.Errorf("%s: must be 1..%d", r.field, r.limit)
		}
	}
	return nil
}

func (c Config) validate() error {
	if c.InstanceID != "" && strings.ContainsAny(c.InstanceID, " \t\r\n") {
		return fmt.Errorf("instance_id: must not contain whitespace")
	}
	if err := checkListenAddr("listen", c.Listen); err != nil {
		return err
	}
	u, err := url.Parse(c.Database.URL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		return fmt.Errorf("database.url: expected PostgreSQL URL")
	}
	if err := c.validateRoutes(); err != nil {
		return err
	}
	if c.Database.MaxOpenConns < 1 || c.Database.MaxOpenConns > 500 {
		return fmt.Errorf("database.max_open_conns: must be 1..500")
	}
	if c.Database.MaxIdleConns < 0 || c.Database.MaxIdleConns > c.Database.MaxOpenConns {
		return fmt.Errorf("database.max_idle_conns: must be 0..database.max_open_conns")
	}
	if c.Database.ConnMaxLifetime < 0 {
		return fmt.Errorf("database.conn_max_lifetime: must be >= 0")
	}
	if address := c.KB.Address; address != "" {
		if err := checkHostPort("kb.address", address); err != nil {
			return err
		}
		if c.Auth.KBServiceTokenEnv == "" {
			return fmt.Errorf("auth.kb_service_token_env: required when kb.address is set")
		}
	}
	if err := checkDurations(
		durationRule{"lifecycle.max_request_duration", c.Lifecycle.MaxRequestDuration, 24 * time.Hour, false, "24h"},
		durationRule{"lifecycle.sweep_interval", c.Lifecycle.SweepInterval, time.Hour, false, "1h"},
		durationRule{"lifecycle.sweep_grace", c.Lifecycle.SweepGrace, time.Hour, true, "1h"},
		durationRule{"lifecycle.admitting_timeout", c.Lifecycle.AdmittingTimeout, time.Hour, false, "1h"},
		durationRule{"lifecycle.readiness_wait", c.Lifecycle.ReadinessWait, time.Minute, true, "1m"},
		durationRule{"lifecycle.drain_timeout", c.Lifecycle.DrainTimeout, time.Hour, false, "1h"},
	); err != nil {
		return err
	}
	if c.Proxy.FirstOutputTimeout < time.Second || c.Proxy.FirstOutputTimeout > 10*time.Minute {
		return fmt.Errorf("proxy.first_output_timeout: must be 1s..10m")
	}
	if c.Proxy.MaxIdleConnsPerHost < 1 || c.Proxy.MaxIdleConnsPerHost > 4096 {
		return fmt.Errorf("proxy.max_idle_conns_per_host: must be 1..4096")
	}
	for _, fn := range []func() error{c.validateAdmission, c.validateRedis, c.validateKafka, c.validateWorker, c.validateMCP} {
		if err := fn(); err != nil {
			return err
		}
	}
	return nil
}

func (c Config) validateAdmission() error {
	if c.Admission.RPM < 0 {
		return fmt.Errorf("admission.rpm: must be >= 0")
	}
	if c.Admission.RPMBurst < 0 {
		return fmt.Errorf("admission.rpm_burst: must be >= 0")
	}
	if c.Admission.RPM == 0 && c.Admission.RPMBurst > 0 {
		return fmt.Errorf("admission.rpm_burst: requires admission.rpm > 0")
	}
	return nil
}

func (c Config) validateMCP() error {
	if c.MCP.OnDemandThreshold != nil {
		if *c.MCP.OnDemandThreshold < 0 || *c.MCP.OnDemandThreshold > MaxMCPOnDemandThreshold {
			return fmt.Errorf("mcp.on_demand_threshold: must be 0..%d", MaxMCPOnDemandThreshold)
		}
	}
	seen := make(map[string]struct{}, len(c.MCPUpstreams))
	for i, u := range c.MCPUpstreams {
		field := fmt.Sprintf("mcp_upstreams[%d]", i)
		if u.ID == "" {
			return fmt.Errorf("%s.id: required", field)
		}
		if !mcpUpstreamIDPattern.MatchString(u.ID) || strings.Contains(u.ID, "__") || strings.HasSuffix(u.ID, "_") {
			return fmt.Errorf("%s.id: must match ^[a-z0-9_-]+$, must not contain \"__\", and must not end with \"_\"", field)
		}
		if _, dup := seen[u.ID]; dup {
			return fmt.Errorf("%s.id: duplicate %q", field, u.ID)
		}
		seen[u.ID] = struct{}{}

		parsed, err := url.Parse(u.URL)
		if err != nil || parsed.Hostname() == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.User != nil || parsed.Fragment != "" {
			return fmt.Errorf("%s.url: expected HTTP(S) URL with hostname and without userinfo or fragment", field)
		}
		if u.APIKeyEnv != "" && strings.ContainsAny(u.APIKeyEnv, " \t\r\n") {
			return fmt.Errorf("%s.api_key_env: must not contain whitespace", field)
		}
		if err := checkDurations(
			durationRule{field + ".timeout", u.Timeout, MaxMCPTimeout, true, "5m"},
			durationRule{field + ".catalog_ttl", u.CatalogTTL, MaxMCPCatalogTTL, true, "24h"},
		); err != nil {
			return err
		}
		if u.MaxResponseBytes < 0 || u.MaxResponseBytes > MaxMCPMaxResponseBytes {
			return fmt.Errorf("%s.max_response_bytes: must be 0..%d", field, MaxMCPMaxResponseBytes)
		}
		if u.Price != nil {
			if err := u.Price.validate(); err != nil {
				return fmt.Errorf("%s.price: %w", field, err)
			}
			if u.Price.PerCall == nil || u.Price.InputPerMTok != nil || u.Price.CachedInputPerMTok != nil || u.Price.OutputPerMTok != nil {
				return fmt.Errorf("%s.price: remote MCP upstreams only support per_call pricing", field)
			}
		}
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
		host = "capgate"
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

func (c Config) validateKafka() error {
	k := c.Kafka
	for i, broker := range k.Brokers {
		if err := checkHostPort(fmt.Sprintf("kafka.brokers[%d]", i), broker); err != nil {
			return err
		}
	}
	if err := checkNoWhitespace(
		struct{ name, value string }{"kafka.usage_topic", k.UsageTopic},
		struct{ name, value string }{"kafka.entitlement_topic", k.EntitlementTopic},
		struct{ name, value string }{"kafka.client_id", k.ClientID},
	); err != nil {
		return err
	}
	return checkDurations(durationRule{"kafka.produce_timeout", k.ProduceTimeout, time.Minute, false, "1m"})
}

func (c Config) validateWorker() error {
	w := c.Worker
	if err := checkDurations(
		durationRule{"worker.relay_interval", w.RelayInterval, time.Minute, false, "1m"},
		durationRule{"worker.outbox_retention", w.OutboxRetention, 365 * 24 * time.Hour, true, "8760h"},
	); err != nil {
		return err
	}
	if err := checkPositiveInts(
		intRangeRule{"worker.relay_batch_size", w.RelayBatchSize, 10_000},
		intRangeRule{"worker.settle_batch_size", w.SettleBatchSize, 10_000},
		intRangeRule{"worker.topic_partitions", int(w.TopicPartitions), 1024},
	); err != nil {
		return err
	}
	if err := checkNoWhitespace(
		struct{ name, value string }{"worker.settle_group", w.SettleGroup},
		struct{ name, value string }{"worker.rollup_group", w.RollupGroup},
	); err != nil {
		return err
	}
	if w.HealthListen != "" {
		return checkListenAddr("worker.health_listen", w.HealthListen)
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
	if err := checkDurations(
		durationRule{"redis.dial_timeout", r.DialTimeout, time.Minute, false, "1m"},
		durationRule{"redis.read_timeout", r.ReadTimeout, time.Minute, false, "1m"},
		durationRule{"redis.write_timeout", r.WriteTimeout, time.Minute, false, "1m"},
		durationRule{"redis.lease_ttl", r.LeaseTTL, 10 * time.Minute, false, "10m"},
		durationRule{"redis.entitlement_l1_ttl", r.EntitlementL1TTL, time.Hour, false, "1h"},
		durationRule{"redis.entitlement_l2_ttl", r.EntitlementL2TTL, 24 * time.Hour, false, "24h"},
		durationRule{"redis.negative_key_ttl", r.NegativeKeyTTL, time.Hour, false, "1h"},
		durationRule{"redis.pg_fallback_timeout", r.PGFallbackTimeout, time.Minute, false, "1m"},
	); err != nil {
		return err
	}
	if r.RenewInterval <= 0 || r.RenewInterval >= r.LeaseTTL {
		return fmt.Errorf("redis.renew_interval: must be positive and < redis.lease_ttl")
	}
	if r.PoolSize < 0 || r.PoolSize > 2048 {
		return fmt.Errorf("redis.pool_size: must be 0..2048")
	}
	return checkPositiveInts(
		intRangeRule{"redis.entitlement_l1_size", r.EntitlementL1Size, 1_000_000},
		intRangeRule{"redis.negative_key_max_entries", r.NegativeKeyMaxEntries, 10_000_000},
	)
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
	Weight   int    `mapstructure:"weight"`
}

// EffectiveWeight returns the positive scheduling weight of the candidate, defaulting to 1.
func (c Candidate) EffectiveWeight() int {
	if c.Weight <= 0 {
		return 1
	}
	return c.Weight
}

type CooldownConfig struct {
	Enabled          *bool         `mapstructure:"enabled"`
	BaseDuration     time.Duration `mapstructure:"base_duration"`
	MaxDuration      time.Duration `mapstructure:"max_duration"`
	FailureThreshold int           `mapstructure:"failure_threshold"`
}

// EffectiveEnabled reports whether upstream cooldown is active (defaults to true).
func (c CooldownConfig) EffectiveEnabled() bool {
	if c.Enabled == nil {
		return true
	}
	return *c.Enabled
}

// WithDefaults fills unset zero-valued CooldownConfig fields with production defaults.
func (c CooldownConfig) WithDefaults() CooldownConfig {
	if c.BaseDuration == 0 {
		c.BaseDuration = 15 * time.Second
	}
	if c.MaxDuration == 0 {
		c.MaxDuration = 5 * time.Minute
	}
	if c.FailureThreshold == 0 {
		c.FailureThreshold = 2
	}
	return c
}

type RoutingConfig struct {
	Strategy string         `mapstructure:"strategy"`
	Affinity string         `mapstructure:"affinity"`
	Cooldown CooldownConfig `mapstructure:"cooldown"`
}

func (r RoutingConfig) EffectiveStrategy() string {
	if r.Strategy == "" {
		return RouteOrdered
	}
	return r.Strategy
}

func (r RoutingConfig) EffectiveAffinity() string {
	if r.Affinity == "" {
		return AffinityAuto
	}
	return r.Affinity
}

type CapabilityMetadata struct {
	DisplayName     string   `mapstructure:"display_name" json:"display_name,omitempty"`
	ContextWindow   int      `mapstructure:"context_window" json:"context_window,omitempty"`
	MaxOutputTokens int      `mapstructure:"max_output_tokens" json:"max_output_tokens,omitempty"`
	ReasoningLevels []string `mapstructure:"reasoning_levels" json:"reasoning_levels,omitempty"`
}

// Clone returns a deep copy of CapabilityMetadata, or nil if m is nil.
func (m *CapabilityMetadata) Clone() *CapabilityMetadata {
	if m == nil {
		return nil
	}
	cp := *m
	cp.ReasoningLevels = slices.Clone(m.ReasoningLevels)
	return &cp
}

type Capability struct {
	Name       string              `mapstructure:"name"`
	Kind       CapabilityKind      `mapstructure:"kind"`
	Metadata   *CapabilityMetadata `mapstructure:"metadata"`
	Candidates []Candidate         `mapstructure:"candidates"`
	Routing    RoutingConfig       `mapstructure:"routing"`
	Price      *PriceConfig        `mapstructure:"price"`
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
		if cap.Metadata != nil {
			if err := validateCapabilityMetadata(field, cap.Metadata); err != nil {
				return err
			}
		}
		if cap.Price != nil {
			if err := cap.Price.validate(); err != nil {
				return fmt.Errorf("%s.price: %w", field, err)
			}
		}
		if err := validateCapabilityRouting(field, cap.Routing); err != nil {
			return err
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
			if candidate.Weight < 0 || candidate.Weight > 1000 {
				return fmt.Errorf("%s.candidates[%d].weight: must be 0..1000", field, j)
			}
		}
	}
	return nil
}

func validateCapabilityMetadata(field string, m *CapabilityMetadata) error {
	if m.ContextWindow < 0 {
		return fmt.Errorf("%s.metadata.context_window: must be >= 0", field)
	}
	if m.MaxOutputTokens < 0 {
		return fmt.Errorf("%s.metadata.max_output_tokens: must be >= 0", field)
	}
	seen := make(map[string]struct{}, len(m.ReasoningLevels))
	for i, level := range m.ReasoningLevels {
		if level == "" || strings.ContainsAny(level, " \t\r\n") {
			return fmt.Errorf("%s.metadata.reasoning_levels[%d]: must be non-empty without whitespace", field, i)
		}
		if _, dup := seen[level]; dup {
			return fmt.Errorf("%s.metadata.reasoning_levels[%d]: duplicate %q", field, i, level)
		}
		seen[level] = struct{}{}
	}
	return nil
}

func validateCapabilityRouting(field string, r RoutingConfig) error {
	switch r.Strategy {
	case "", RouteOrdered, RouteWeighted:
	default:
		return fmt.Errorf("%s.routing.strategy: must be ordered or weighted", field)
	}
	switch r.Affinity {
	case "", AffinityAuto, AffinitySession, AffinityWithinTurn, AffinityOff:
	default:
		return fmt.Errorf("%s.routing.affinity: must be auto, session, within_turn or off", field)
	}
	cd := r.Cooldown
	if cd.BaseDuration < 0 || cd.BaseDuration > time.Hour {
		return fmt.Errorf("%s.routing.cooldown.base_duration: must be 0..1h", field)
	}
	if cd.MaxDuration < 0 || cd.MaxDuration > time.Hour {
		return fmt.Errorf("%s.routing.cooldown.max_duration: must be 0..1h", field)
	}
	eff := cd.WithDefaults()
	if eff.BaseDuration > eff.MaxDuration {
		return fmt.Errorf("%s.routing.cooldown.base_duration: must be <= max_duration", field)
	}
	if cd.FailureThreshold < 0 || cd.FailureThreshold > 100 {
		return fmt.Errorf("%s.routing.cooldown.failure_threshold: must be 0..100", field)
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
