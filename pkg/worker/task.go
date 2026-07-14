package worker

import (
	"fmt"

	pb "github.com/morcux/run-hub/proto"
)

// Task is one unit of work delivered to a handler. Its log methods stream
// lines to the caller live, before the handler returns.
type Task struct {
	RequestID string
	Action    string
	Payload   string

	w *Worker
}

// Log streams a stdout line to the caller.
func (t *Task) Log(text string) {
	t.sendLog(pb.LogLine_STDOUT, text)
}

// Logf streams a formatted stdout line to the caller.
func (t *Task) Logf(format string, args ...any) {
	t.sendLog(pb.LogLine_STDOUT, fmt.Sprintf(format, args...))
}

// LogStderr streams a stderr line to the caller.
func (t *Task) LogStderr(text string) {
	t.sendLog(pb.LogLine_STDERR, text)
}

func (t *Task) sendLog(stream pb.LogLine_Stream, text string) {
	t.w.send(&pb.ClientMessage{
		RequestId: t.RequestID,
		MessageType: &pb.ClientMessage_Log{Log: &pb.LogLine{
			Stream: stream,
			Text:   text,
		}},
	})
}
