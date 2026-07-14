package worker

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/morcux/run-hub/proto"
)

// fakeStream records sent messages; only Send is ever called by dispatch.
type fakeStream struct {
	pb.HubService_ConnectClient
	mu   sync.Mutex
	sent []*pb.ClientMessage
}

func (f *fakeStream) Send(m *pb.ClientMessage) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sent = append(f.sent, m)
	return nil
}

func (f *fakeStream) messages() []*pb.ClientMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*pb.ClientMessage(nil), f.sent...)
}

func newTestWorker(t *testing.T) (*Worker, *fakeStream) {
	t.Helper()
	w, err := New(Config{ClientID: "w1", MasterAddr: "test:0"})
	if err != nil {
		t.Fatal(err)
	}
	fs := &fakeStream{}
	w.stream = fs
	return w, fs
}

func lastMessage(t *testing.T, fs *fakeStream) *pb.ClientMessage {
	t.Helper()
	msgs := fs.messages()
	if len(msgs) == 0 {
		t.Fatal("no messages sent")
	}
	return msgs[len(msgs)-1]
}

func TestNewValidatesConfig(t *testing.T) {
	if _, err := New(Config{MasterAddr: "x"}); err == nil {
		t.Error("missing ClientID must be rejected")
	}
	if _, err := New(Config{ClientID: "x"}); err == nil {
		t.Error("missing MasterAddr must be rejected")
	}
}

func TestDispatchUnknownAction(t *testing.T) {
	w, fs := newTestWorker(t)

	w.dispatch(context.Background(), &pb.ServerMessage{RequestId: "r1", Action: "nope"})

	msg := lastMessage(t, fs)
	if msg.GetErrorMessage() == "" || !strings.Contains(msg.GetErrorMessage(), "unknown action") {
		t.Errorf("got %+v, want unknown-action error", msg)
	}
}

func TestDispatchSuccessAndLogs(t *testing.T) {
	w, fs := newTestWorker(t)
	w.Handle("greet", func(ctx context.Context, task *Task) (Result, error) {
		task.Log("hello " + task.Payload)
		return Result{}, nil
	})

	w.dispatch(context.Background(), &pb.ServerMessage{RequestId: "r1", Action: "greet", Payload: "world"})

	msgs := fs.messages()
	if len(msgs) != 2 {
		t.Fatalf("sent %d messages, want log + result", len(msgs))
	}
	if log := msgs[0].GetLog(); log == nil || log.Text != "hello world" || log.Stream != pb.LogLine_STDOUT {
		t.Errorf("log message = %+v", msgs[0])
	}
	res := msgs[1].GetResult()
	if res == nil || res.ExitCode != 0 || res.Message == "" {
		t.Errorf("result = %+v, want exit 0 with default message", msgs[1])
	}
	if msgs[1].RequestId != "r1" || msgs[1].ClientId != "w1" {
		t.Errorf("result routing fields = %q/%q", msgs[1].RequestId, msgs[1].ClientId)
	}
}

func TestDispatchHandlerError(t *testing.T) {
	w, fs := newTestWorker(t)
	w.Handle("boom", func(ctx context.Context, task *Task) (Result, error) {
		return Result{}, errors.New("disk on fire")
	})

	w.dispatch(context.Background(), &pb.ServerMessage{RequestId: "r1", Action: "boom"})

	if msg := lastMessage(t, fs); msg.GetErrorMessage() != "disk on fire" {
		t.Errorf("got %+v, want the handler error", msg)
	}
}

func TestDispatchRecoversPanic(t *testing.T) {
	w, fs := newTestWorker(t)
	w.Handle("panic", func(ctx context.Context, task *Task) (Result, error) {
		panic("oops")
	})

	w.dispatch(context.Background(), &pb.ServerMessage{RequestId: "r1", Action: "panic"})

	if msg := lastMessage(t, fs); !strings.Contains(msg.GetErrorMessage(), "panicked") {
		t.Errorf("got %+v, want panic error", msg)
	}
}

// A handler that fails because the deadline killed its work is reported as
// a timeout.
func TestDispatchTimeoutAttribution(t *testing.T) {
	w, fs := newTestWorker(t)
	w.Handle("slow", func(ctx context.Context, task *Task) (Result, error) {
		<-ctx.Done()
		return Result{}, ctx.Err()
	})

	w.dispatch(context.Background(), &pb.ServerMessage{RequestId: "r1", Action: "slow", TimeoutSeconds: 1})

	if msg := lastMessage(t, fs); !strings.Contains(msg.GetErrorMessage(), "timed out after 1s") {
		t.Errorf("got %+v, want timeout error", msg)
	}
}

// A handler that ignores ctx and still succeeds after the deadline produced
// a valid result — it must not be misreported as a timeout.
func TestDispatchSuccessAfterDeadlineIsNotTimeout(t *testing.T) {
	w, fs := newTestWorker(t)
	w.Handle("stubborn", func(ctx context.Context, task *Task) (Result, error) {
		time.Sleep(1200 * time.Millisecond) // outlives the 1s deadline
		return Result{Message: "made it anyway"}, nil
	})

	w.dispatch(context.Background(), &pb.ServerMessage{RequestId: "r1", Action: "stubborn", TimeoutSeconds: 1})

	msg := lastMessage(t, fs)
	if msg.GetErrorMessage() != "" {
		t.Fatalf("reported as error %q, want a result", msg.GetErrorMessage())
	}
	if res := msg.GetResult(); res == nil || res.Message != "made it anyway" {
		t.Errorf("result = %+v, want the handler's result", msg)
	}
}
