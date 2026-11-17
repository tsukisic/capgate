package config

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/viper"

	"github.com/tsukisic/gateway/internal/protocol"
)

type Config struct {
	Lifecycle struct {
		MaxRequestDuration time.Duration `mapstructure:"max_request_duration"`
		SweepInterval      time.Duration `mapstructure:"sweep_interval"`
		ReadinessWait      time.Duration `mapstructure:"readiness_wait"`
		DrainTimeout       time.Duration `mapstructure:"drain_timeout"`
	} `mapstructure:"lifecycle"`
	Upstreams    []Upstream   `mapstructure:"upstreams"`
	Capabilities []Capability `mapstructure:"capabilities"`
	Listen       string       `mapstructure:"listen"`
	Database     struct {
		URL string `mapstructure:"url"`
	} `mapstructure:"database"`
	Auth struct {
		StaticToken string `mapstructure:"static_token"`
	} `mapstructure:"auth"`
}

func Load(path string) (Config, error) {
	var cfg Config
	v := viper.New()
	v.SetConfigFile(path)
	v.SetDefault("lifecycle.max_request_duration", "30m")
	v.SetDefault("lifecycle.sweep_interval", "1m")
	v.SetDefault("lifecycle.readiness_wait", "5s")
	v.SetDefault("lifecycle.drain_timeout", "120s")
	v.SetEnvPrefix("GW")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()
	v.AllowEmptyEnv(true)
	for _, key := range []string{"listen", "database.url", "auth.static_token"} {
		if err := v.BindEnv(key); err != nil {
			return cfg, err
		}
	}
	if err := v.ReadInConfig(); err != nil {
		return cfg, fmt.Errorf("config: %w", err)
	}
	if err := v.UnmarshalExact(&cfg); err != nil {
		return cfg, fmt.Errorf("config: %w", err)
	}
	if err := cfg.validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func (c Config) validate() error {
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
	if c.Lifecycle.MaxRequestDuration <= 0 || c.Lifecycle.MaxRequestDuration > 24*time.Hour {
		return fmt.Errorf("lifecycle.max_request_duration: must be positive and <=24h")
	}
	if c.Lifecycle.SweepInterval <= 0 || c.Lifecycle.SweepInterval > time.Hour {
		return fmt.Errorf("lifecycle.sweep_interval: must be positive and <=1h")
	}
	if c.Lifecycle.ReadinessWait < 0 || c.Lifecycle.ReadinessWait > time.Minute {
		return fmt.Errorf("lifecycle.readiness_wait: must be 0..1m")
	}
	if c.Lifecycle.DrainTimeout <= 0 || c.Lifecycle.DrainTimeout > time.Hour {
		return fmt.Errorf("lifecycle.drain_timeout: must be positive and <=1h")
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
}

func (c Config) validateRoutes() error {
	upstreams := make(map[string]bool)
	for i, u := range c.Upstreams {
		field := fmt.Sprintf("upstreams[%d]", i)
		parsed, err := url.Parse(u.BaseURL)
		if err != nil || parsed.Hostname() == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
			return fmt.Errorf("%s.base_url: expected HTTP URL without credentials, query or fragment", field)
		}
		if u.ID == "" {
			return fmt.Errorf("%s.id: required", field)
		}
		if upstreams[u.ID] {
			return fmt.Errorf("%s.id: duplicate %q", field, u.ID)
		}
		if u.Protocol != protocol.ProtocolChat && u.Protocol != protocol.ProtocolResponses {
			return fmt.Errorf("%s.protocol: must be chat or responses", field)
		}
		if u.APIKeyEnv == "" {
			return fmt.Errorf("%s.api_key_env: required", field)
		}
		if u.MaxConcurrency < 1 {
			return fmt.Errorf("%s.max_concurrency: must be positive", field)
		}
		upstreams[u.ID] = true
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
		if cap.Kind != CapabilityChat {
			return fmt.Errorf("%s.kind: must be %q", field, CapabilityChat)
		}
		if len(cap.Candidates) == 0 {
			return fmt.Errorf("%s.candidates: at least one candidate required", field)
		}
		names[cap.Name] = true
		for j, candidate := range cap.Candidates {
			if !upstreams[candidate.Upstream] {
				return fmt.Errorf("%s.candidates[%d].upstream: unknown upstream %q", field, j, candidate.Upstream)
			}
			if candidate.Model == "" {
				return fmt.Errorf("%s.candidates[%d].model: required", field, j)
			}
		}
	}
	return nil
}

type CapabilityKind string

const CapabilityChat CapabilityKind = "chat"
