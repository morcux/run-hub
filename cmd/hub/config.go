package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/confmap"
	"github.com/knadh/koanf/providers/env"
	"github.com/knadh/koanf/providers/file"
	"github.com/knadh/koanf/v2"
)

type config struct {
	GRPCAddr   string `koanf:"grpc_addr"`
	HTTPAddr   string `koanf:"http_addr"`
	CORSOrigin string `koanf:"cors_origin"`
	TLS        struct {
		Cert string `koanf:"cert"`
		Key  string `koanf:"key"`
	} `koanf:"tls"`
	Auth struct {
		Token     string `koanf:"token"`
		TokenFile string `koanf:"token_file"`
	} `koanf:"auth"`
}

var envKeys = map[string]string{
	"HUB_GRPC_ADDR":   "grpc_addr",
	"HUB_HTTP_ADDR":   "http_addr",
	"HUB_CORS_ORIGIN": "cors_origin",
	"HUB_TLS_CERT":    "tls.cert",
	"HUB_TLS_KEY":     "tls.key",
	"HUB_TOKEN":       "auth.token",
	"HUB_TOKEN_FILE":  "auth.token_file",
}

func loadConfig() (config, error) {
	configPath := flag.String("config", "", "path to YAML config file")
	flag.Parse()

	k := koanf.New(".")

	defaults := map[string]any{
		"grpc_addr":   ":50051",
		"http_addr":   ":8080",
		"cors_origin": "*",
	}
	if err := k.Load(confmap.Provider(defaults, "."), nil); err != nil {
		return config{}, fmt.Errorf("load defaults: %w", err)
	}

	if *configPath != "" {
		if err := k.Load(file.Provider(*configPath), yaml.Parser()); err != nil {
			return config{}, fmt.Errorf("load config file %s: %w", *configPath, err)
		}
	}

	if err := k.Load(env.Provider("HUB_", ".", func(s string) string {
		return envKeys[s] // unknown vars map to "" and are dropped
	}), nil); err != nil {
		return config{}, fmt.Errorf("load environment: %w", err)
	}

	var cfg config
	if err := k.Unmarshal("", &cfg); err != nil {
		return config{}, fmt.Errorf("unmarshal config: %w", err)
	}

	if cfg.Auth.TokenFile != "" {
		raw, err := os.ReadFile(cfg.Auth.TokenFile)
		if err != nil {
			return config{}, fmt.Errorf("read token file: %w", err)
		}
		cfg.Auth.Token = strings.TrimSpace(string(raw))
	}
	return cfg, nil
}

func (c config) UseTLS() bool {
	return c.TLS.Cert != "" && c.TLS.Key != ""
}
