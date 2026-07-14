package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/morcux/run-hub/internal/hub"
	pb "github.com/morcux/run-hub/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func main() {
	cfg, err := loadConfig()
	if err != nil {
		slog.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	token := cfg.Auth.Token
	if token == "" {
		slog.Warn("no auth token configured — authentication is DISABLED, do not run like this outside local development")
	}

	registry := hub.NewRegistry()
	store := hub.NewTaskStore()
	hubServer := hub.NewHubServer(registry, store)
	api := hub.NewAPIHandler(registry, store)

	var grpcOpts []grpc.ServerOption
	if token != "" {
		grpcOpts = append(grpcOpts, grpc.StreamInterceptor(hub.StreamAuthInterceptor(token)))
	}

	if cfg.UseTLS() {
		creds, err := credentials.NewServerTLSFromFile(cfg.TLS.Cert, cfg.TLS.Key)
		if err != nil {
			slog.Error("failed to load TLS credentials", "error", err)
			os.Exit(1)
		}
		grpcOpts = append(grpcOpts, grpc.Creds(creds))
	} else {
		slog.Warn("TLS is DISABLED — traffic is unencrypted, do not run like this outside local development")
	}

	grpcServer := grpc.NewServer(grpcOpts...)
	pb.RegisterHubServiceServer(grpcServer, hubServer)

	var httpHandler http.Handler = api.Routes()
	if token != "" {
		httpHandler = hub.RequireBearerToken(token, httpHandler)
	}
	httpHandler = hub.CORS(cfg.CORSOrigin, httpHandler)
	httpServer := &http.Server{Addr: cfg.HTTPAddr, Handler: httpHandler}

	errCh := make(chan error, 2)

	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		slog.Error("failed to listen", "addr", cfg.GRPCAddr, "error", err)
		os.Exit(1)
	}
	go func() {
		slog.Info("gRPC server listening", "addr", cfg.GRPCAddr, "tls", cfg.UseTLS())
		errCh <- grpcServer.Serve(lis)
	}()
	go func() {
		slog.Info("HTTP server listening", "addr", cfg.HTTPAddr, "tls", cfg.UseTLS())
		if cfg.UseTLS() {
			errCh <- httpServer.ListenAndServeTLS(cfg.TLS.Cert, cfg.TLS.Key)
		} else {
			errCh <- httpServer.ListenAndServe()
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	select {
	case err := <-errCh:
		slog.Error("server failed", "error", err)
		os.Exit(1)
	case sig := <-sigCh:
		slog.Info("shutting down", "signal", sig.String())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(ctx); err != nil {
		slog.Warn("HTTP shutdown failed", "error", err)
	}
	grpcServer.GracefulStop()
}
