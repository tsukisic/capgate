package config

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"

	"github.com/spf13/viper"
)

type Config struct {
	Listen   string `mapstructure:"listen"`
	Database struct {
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
	return nil
}
