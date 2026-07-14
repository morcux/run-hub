package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/morcux/run-hub/pkg/worker"
)

func main() {
	cfg := loadConfig()

	if cfg.Token == "" {
		slog.Warn("HUB_TOKEN is not set — connecting without authentication")
	}

	w, err := worker.New(worker.Config{
		ClientID:   cfg.ClientID,
		MasterAddr: cfg.MasterAddr,
		Token:      cfg.Token,
		TLSCAFile:  cfg.TLSCA,
		UseTLS:     cfg.UseTLS,
	})
	if err != nil {
		slog.Error("failed to create worker", "error", err)
		os.Exit(1)
	}

	w.Handle("run", func(ctx context.Context, t *worker.Task) (worker.Result, error) {
		return runCommand(ctx, t, exec.CommandContext(ctx, "sh", "-c", t.Payload))
	})
	w.Handle("ping", func(ctx context.Context, t *worker.Task) (worker.Result, error) {
		return runCommand(ctx, t, exec.CommandContext(ctx, "ping", "-c", "4", "google.com"))
	})

	if err := w.Run(context.Background()); err != nil {
		slog.Error("worker stopped", "error", err)
		os.Exit(1)
	}
}

func runCommand(ctx context.Context, t *worker.Task, cmd *exec.Cmd) (worker.Result, error) {
	cmd.WaitDelay = 5 * time.Second

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return worker.Result{}, fmt.Errorf("create stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return worker.Result{}, fmt.Errorf("create stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return worker.Result{}, fmt.Errorf("start command: %w", err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go streamLines(&wg, stdout, t.Log)
	go streamLines(&wg, stderr, t.LogStderr)
	wg.Wait()
	waitErr := cmd.Wait()

	if ctx.Err() != nil {
		return worker.Result{}, ctx.Err()
	}

	result := worker.Result{ExitCode: int32(cmd.ProcessState.ExitCode())}
	if waitErr != nil {
		result.Message = waitErr.Error()
	}
	return result, nil
}

func streamLines(wg *sync.WaitGroup, r io.Reader, logLine func(string)) {
	defer wg.Done()
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		logLine(scanner.Text())
	}
}
