package hub

import (
	"errors"
	"io"
	"log/slog"
	"time"

	pb "github.com/morcux/run-hub/proto"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const heartbeatTimeout = 45 * time.Second

type HubServer struct {
	pb.UnimplementedHubServiceServer
	registry *Registry
	store    *TaskStore
}

func NewHubServer(registry *Registry, store *TaskStore) *HubServer {
	return &HubServer{registry: registry, store: store}
}

func (hs *HubServer) Connect(stream pb.HubService_ConnectServer) error {
	msg, err := stream.Recv()
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "failed to receive initial message: %v", err)
	}

	hello := msg.GetHello()
	if hello == nil {
		return status.Error(codes.InvalidArgument, "first message must be a hello")
	}
	if hello.GetProtocolVersion() != pb.ProtocolVersion {
		return status.Errorf(codes.FailedPrecondition,
			"unsupported protocol version %d, hub speaks %d — update your worker or hub",
			hello.GetProtocolVersion(), pb.ProtocolVersion)
	}

	clientID := msg.GetClientId()
	if clientID == "" {
		return status.Error(codes.InvalidArgument, "client ID is required")
	}

	conn := NewConnection(clientID, stream)
	if err := hs.registry.Register(conn); err != nil {
		return status.Error(codes.AlreadyExists, err.Error())
	}

	slog.Info("client connected", "clientId", clientID)
	defer func() {
		hs.registry.Unregister(clientID)
		hs.store.FailRunningForClient(clientID)
		slog.Info("client disconnected", "clientId", clientID)
	}()

	recvCh := make(chan *pb.ClientMessage)
	errCh := make(chan error, 1)
	go func() {
		for {
			m, err := stream.Recv()
			if err != nil {
				errCh <- err
				return
			}
			select {
			case recvCh <- m:
			case <-stream.Context().Done():
				return
			}
		}
	}()

	ticker := time.NewTicker(heartbeatTimeout / 3)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if time.Since(conn.LastSeen()) > heartbeatTimeout {
				slog.Warn("heartbeat timeout, dropping client", "clientId", clientID)
				return status.Error(codes.DeadlineExceeded, "heartbeat timeout")
			}

		case err := <-errCh:
			if errors.Is(err, io.EOF) {
				return nil
			}
			slog.Warn("receive failed", "clientId", clientID, "error", err)
			return err

		case inMsg := <-recvCh:
			conn.Touch()

			switch m := inMsg.MessageType.(type) {
			case *pb.ClientMessage_Heartbeat:
				slog.Debug("heartbeat", "clientId", clientID)

			case *pb.ClientMessage_Log:
				hs.store.AppendLog(clientID, inMsg.RequestId, logStreamName(m.Log.GetStream()), m.Log.GetText())

			case *pb.ClientMessage_Result:
				hs.store.Complete(clientID, inMsg.RequestId, m.Result.GetExitCode(), m.Result.GetMessage())

			case *pb.ClientMessage_ErrorMessage:
				slog.Warn("task failed on worker", "clientId", clientID, "requestId", inMsg.RequestId, "error", m.ErrorMessage)
				hs.store.Fail(clientID, inMsg.RequestId, m.ErrorMessage)

			default:
				slog.Warn("unknown message type", "clientId", clientID)
			}
		}
	}
}

func logStreamName(s pb.LogLine_Stream) string {
	if s == pb.LogLine_STDERR {
		return "stderr"
	}
	return "stdout"
}
