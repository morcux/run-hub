package main

import (
	"flag"
	"os"
)

type config struct {
	ClientID   string
	MasterAddr string
	UseTLS     bool
	TLSCA      string
	Token      string
}

func loadConfig() config {
	var cfg config
	flag.StringVar(&cfg.ClientID, "client-id", envOr("HUB_CLIENT_ID", "client-1"), "unique worker identifier")
	flag.StringVar(&cfg.MasterAddr, "master-addr", envOr("HUB_MASTER_ADDR", "localhost:50051"), "hub gRPC address")
	flag.BoolVar(&cfg.UseTLS, "tls", os.Getenv("HUB_TLS") == "true", "connect with TLS using system CA roots")
	flag.StringVar(&cfg.TLSCA, "tls-ca", envOr("HUB_TLS_CA", ""), "connect with TLS trusting this CA certificate file")
	flag.Parse()

	cfg.Token = os.Getenv("HUB_TOKEN")
	return cfg
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
