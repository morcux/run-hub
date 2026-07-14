// Package worker is the SDK for building run-hub workers. A worker connects
// to a hub, registers handlers for named actions, and streams logs and
// results back while the hub takes care of routing them to callers.
//
// Minimal usage:
//
//	w, err := worker.New(worker.Config{
//		ClientID:   "my-worker",
//		MasterAddr: "hub.example.com:50051",
//		Token:      os.Getenv("HUB_TOKEN"),
//	})
//	w.Handle("greet", func(ctx context.Context, t *worker.Task) (worker.Result, error) {
//		t.Log("hello, " + t.Payload)
//		return worker.Result{}, nil
//	})
//	err = w.Run(ctx)
package worker

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	pb "github.com/morcux/run-hub/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const (
	defaultHeartbeatInterval = 15 * time.Second
	defaultReconnectDelay    = 3 * time.Second
)

// Config configures a Worker. The SDK never reads flags or environment
// variables itself — populate this struct however your program prefers.
type Config struct {
	// ClientID uniquely identifies this worker on the hub. Required.
	ClientID string
	// MasterAddr is the hub's gRPC address, e.g. "hub.example.com:50051". Required.
	MasterAddr string
	// Token is the shared secret expected by the hub. Empty connects
	// without authentication.
	Token string

	// TLSCAFile enables TLS trusting the given CA certificate file.
	TLSCAFile string
	// UseTLS enables TLS with the system certificate pool.
	UseTLS bool
	// Credentials overrides TLSCAFile/UseTLS with custom transport
	// credentials when set.
	Credentials credentials.TransportCredentials

	// HeartbeatInterval defaults to 15s.
	HeartbeatInterval time.Duration
	// ReconnectDelay is the pause between reconnect attempts. Defaults to 3s.
	ReconnectDelay time.Duration
	// Logger defaults to slog.Default().
	Logger *slog.Logger
}

// Result is what a handler reports back to the caller on completion.
// The zero value means success with exit code 0.
type Result struct {
	ExitCode int32
	// Message defaults to "task completed successfully" when empty.
	Message string
}

// HandlerFunc executes one task. Log lines sent through Task stream to the
// caller live. Returning a non-nil error reports an infrastructure failure;
// a task that ran but failed (non-zero exit) is a Result, not an error.
// The context carries the task timeout requested by the caller.
type HandlerFunc func(ctx context.Context, task *Task) (Result, error)

// Worker maintains a connection to a hub and executes tasks with the
// registered handlers. Create one with New, register actions with Handle,
// then call Run.
type Worker struct {
	cfg      Config
	log      *slog.Logger
	handlers map[string]HandlerFunc

	sendMu sync.Mutex
	stream pb.HubService_ConnectClient
}

// New validates the config and returns a Worker ready for Handle and Run.
func New(cfg Config) (*Worker, error) {
	if cfg.ClientID == "" {
		return nil, errors.New("worker: Config.ClientID is required")
	}
	if cfg.MasterAddr == "" {
		return nil, errors.New("worker: Config.MasterAddr is required")
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = defaultHeartbeatInterval
	}
	if cfg.ReconnectDelay <= 0 {
		cfg.ReconnectDelay = defaultReconnectDelay
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Worker{
		cfg:      cfg,
		log:      cfg.Logger.With("clientId", cfg.ClientID),
		handlers: make(map[string]HandlerFunc),
	}, nil
}

// Handle registers a handler for an action. Must be called before Run.
func (w *Worker) Handle(action string, h HandlerFunc) {
	w.handlers[action] = h
}

// Run connects to the hub and serves tasks, reconnecting on failure,
// until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) error {
	creds, err := w.transportCredentials()
	if err != nil {
		return fmt.Errorf("worker: configure TLS: %w", err)
	}

	for {
		if err := w.runSession(ctx, creds); err != nil && ctx.Err() == nil {
			w.log.Error("session ended", "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(w.cfg.ReconnectDelay):
			w.log.Info("reconnecting", "delay", w.cfg.ReconnectDelay)
		}
	}
}

func (w *Worker) transportCredentials() (credentials.TransportCredentials, error) {
	switch {
	case w.cfg.Credentials != nil:
		return w.cfg.Credentials, nil
	case w.cfg.TLSCAFile != "":
		return credentials.NewClientTLSFromFile(w.cfg.TLSCAFile, "")
	case w.cfg.UseTLS:
		return credentials.NewTLS(&tls.Config{}), nil
	default:
		w.log.Warn("TLS is DISABLED — traffic is unencrypted, do not run like this outside local development")
		return insecure.NewCredentials(), nil
	}
}

func (w *Worker) runSession(ctx context.Context, creds credentials.TransportCredentials) error {
	conn, err := grpc.NewClient(w.cfg.MasterAddr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return fmt.Errorf("dial hub: %w", err)
	}
	defer conn.Close()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	if w.cfg.Token != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+w.cfg.Token)
	}

	stream, err := pb.NewHubServiceClient(conn).Connect(ctx)
	if err != nil {
		return fmt.Errorf("open stream: %w", err)
	}

	w.sendMu.Lock()
	w.stream = stream
	w.sendMu.Unlock()

	if err := w.send(&pb.ClientMessage{
		MessageType: &pb.ClientMessage_Hello{Hello: &pb.Hello{
			ProtocolVersion: pb.ProtocolVersion,
		}},
	}); err != nil {
		return fmt.Errorf("hello: %w", err)
	}
	w.log.Info("connected to hub", "addr", w.cfg.MasterAddr)

	go w.heartbeatLoop(ctx)

	for {
		inMsg, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("stream closed: %w", err)
		}
		w.log.Info("task received", "requestId", inMsg.RequestId, "action", inMsg.Action, "timeoutSec", inMsg.TimeoutSeconds)
		go w.dispatch(ctx, inMsg)
	}
}

func (w *Worker) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(w.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := w.send(&pb.ClientMessage{
				MessageType: &pb.ClientMessage_Heartbeat{Heartbeat: true},
			}); err != nil {
				return
			}
		}
	}
}

func (w *Worker) dispatch(ctx context.Context, msg *pb.ServerMessage) {
	handler, ok := w.handlers[msg.Action]
	if !ok {
		w.sendError(msg.RequestId, fmt.Sprintf("unknown action %q", msg.Action))
		return
	}

	if msg.TimeoutSeconds > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(msg.TimeoutSeconds)*time.Second)
		defer cancel()
	}

	// A panicking handler must not kill the whole worker.
	defer func() {
		if r := recover(); r != nil {
			w.log.Error("handler panicked", "action", msg.Action, "panic", r)
			w.sendError(msg.RequestId, fmt.Sprintf("handler panicked: %v", r))
		}
	}()

	task := &Task{
		RequestID: msg.RequestId,
		Action:    msg.Action,
		Payload:   msg.Payload,
		w:         w,
	}

	result, err := handler(ctx, task)

	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			w.sendError(msg.RequestId, fmt.Sprintf("task timed out after %ds", msg.TimeoutSeconds))
			return
		}
		w.sendError(msg.RequestId, err.Error())
		return
	}
	if result.Message == "" {
		result.Message = "task completed successfully"
	}
	w.send(&pb.ClientMessage{
		RequestId: msg.RequestId,
		MessageType: &pb.ClientMessage_Result{Result: &pb.TaskResult{
			ExitCode: result.ExitCode,
			Message:  result.Message,
		}},
	})
}

// send serializes writes: heartbeats and concurrent tasks share one stream,
// and gRPC streams are not safe for concurrent Send.
func (w *Worker) send(msg *pb.ClientMessage) error {
	w.sendMu.Lock()
	defer w.sendMu.Unlock()
	msg.ClientId = w.cfg.ClientID
	return w.stream.Send(msg)
}

func (w *Worker) sendError(requestID, message string) {
	w.send(&pb.ClientMessage{
		RequestId:   requestID,
		MessageType: &pb.ClientMessage_ErrorMessage{ErrorMessage: message},
	})
}
