package hub

import (
	"log/slog"
	"sync"
	"time"
)

const (
	maxTasks       = 1000
	maxLogsPerTask = 10000

	StatusRunning   = "running"
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"
	StatusError     = "error"
)

type Event struct {
	Type     string    `json:"-"` // "log" | "result" | "error" — the SSE event name
	Stream   string    `json:"stream,omitempty"`
	Text     string    `json:"text,omitempty"`
	ExitCode *int32    `json:"exitCode,omitempty"`
	Time     time.Time `json:"time"`
}

type LogEntry struct {
	Stream string    `json:"stream"`
	Text   string    `json:"text"`
	Time   time.Time `json:"time"`
}

type TaskRecord struct {
	RequestID  string     `json:"requestId"`
	ClientID   string     `json:"clientId"`
	Action     string     `json:"action"`
	Payload    string     `json:"payload"`
	Status     string     `json:"status"`
	ExitCode   *int32     `json:"exitCode,omitempty"`
	Message    string     `json:"message,omitempty"`
	StartedAt  time.Time  `json:"startedAt"`
	FinishedAt *time.Time `json:"finishedAt,omitempty"`
	LogCount   int        `json:"logCount"`

	logs         []LogEntry
	droppedLines int
}

type TaskStore struct {
	mu      sync.RWMutex
	tasks   map[string]*TaskRecord
	order   []string
	subs    map[string]map[int]chan Event
	nextSub int
}

func NewTaskStore() *TaskStore {
	return &TaskStore{
		tasks: make(map[string]*TaskRecord),
		subs:  make(map[string]map[int]chan Event),
	}
}

func (s *TaskStore) Start(requestID, clientID, action, payload string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.tasks[requestID] = &TaskRecord{
		RequestID: requestID,
		ClientID:  clientID,
		Action:    action,
		Payload:   payload,
		Status:    StatusRunning,
		StartedAt: time.Now(),
	}
	s.order = append(s.order, requestID)
	s.evictLocked()
}

func (s *TaskStore) AppendLog(clientID, requestID, stream, text string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[requestID]
	if !ok || t.Status != StatusRunning {
		return
	}
	if t.ClientID != clientID {
		slog.Warn("dropping log for task owned by another worker",
			"requestId", requestID, "owner", t.ClientID, "sender", clientID)
		return
	}
	entry := LogEntry{Stream: stream, Text: text, Time: time.Now()}
	if len(t.logs) < maxLogsPerTask {
		t.logs = append(t.logs, entry)
	} else {
		t.droppedLines++
	}
	t.LogCount++
	s.publishLocked(requestID, Event{Type: "log", Stream: stream, Text: text, Time: entry.Time})
}

func (s *TaskStore) Complete(clientID, requestID string, exitCode int32, message string) {
	status := StatusSucceeded
	if exitCode != 0 {
		status = StatusFailed
	}
	s.finish(clientID, requestID, status, &exitCode, message)
}

func (s *TaskStore) Fail(clientID, requestID, message string) {
	s.finish(clientID, requestID, StatusError, nil, message)
}

func (s *TaskStore) FailRunningForClient(clientID string) {
	s.mu.Lock()
	var ids []string
	for id, t := range s.tasks {
		if t.ClientID == clientID && t.Status == StatusRunning {
			ids = append(ids, id)
		}
	}
	s.mu.Unlock()

	for _, id := range ids {
		s.Fail(clientID, id, "worker disconnected")
	}
}

func (s *TaskStore) finish(clientID, requestID, status string, exitCode *int32, message string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[requestID]
	if !ok || t.Status != StatusRunning {
		return
	}
	if t.ClientID != clientID {
		slog.Warn("dropping result for task owned by another worker",
			"requestId", requestID, "owner", t.ClientID, "sender", clientID)
		return
	}
	now := time.Now()
	t.Status = status
	t.ExitCode = exitCode
	t.Message = message
	t.FinishedAt = &now

	eventType := "result"
	if status == StatusError {
		eventType = "error"
	}
	s.publishLocked(requestID, Event{Type: eventType, Text: message, ExitCode: exitCode, Time: now})

	for _, ch := range s.subs[requestID] {
		close(ch)
	}
	delete(s.subs, requestID)
}

func (s *TaskStore) Subscribe(requestID string) (history []Event, events <-chan Event, cancel func(), ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, exists := s.tasks[requestID]
	if !exists {
		return nil, nil, nil, false
	}

	history = make([]Event, 0, len(t.logs)+1)
	for _, l := range t.logs {
		history = append(history, Event{Type: "log", Stream: l.Stream, Text: l.Text, Time: l.Time})
	}
	if t.Status != StatusRunning {
		eventType := "result"
		if t.Status == StatusError {
			eventType = "error"
		}
		finished := t.StartedAt
		if t.FinishedAt != nil {
			finished = *t.FinishedAt
		}
		history = append(history, Event{Type: eventType, Text: t.Message, ExitCode: t.ExitCode, Time: finished})
		closed := make(chan Event)
		close(closed)
		return history, closed, func() {}, true
	}

	ch := make(chan Event, 128)
	id := s.nextSub
	s.nextSub++
	if s.subs[requestID] == nil {
		s.subs[requestID] = make(map[int]chan Event)
	}
	s.subs[requestID][id] = ch

	cancel = func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if set, ok := s.subs[requestID]; ok {
			if _, live := set[id]; live {
				delete(set, id)
				close(ch)
			}
		}
	}
	return history, ch, cancel, true
}

func (s *TaskStore) Get(requestID string) (TaskRecord, []LogEntry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	t, ok := s.tasks[requestID]
	if !ok {
		return TaskRecord{}, nil, false
	}
	logs := make([]LogEntry, len(t.logs))
	copy(logs, t.logs)
	return *t, logs, true
}

func (s *TaskStore) List(limit int) []TaskRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if limit <= 0 || limit > len(s.order) {
		limit = len(s.order)
	}
	out := make([]TaskRecord, 0, limit)
	for i := len(s.order) - 1; i >= 0 && len(out) < limit; i-- {
		if t, ok := s.tasks[s.order[i]]; ok {
			out = append(out, *t)
		}
	}
	return out
}

func (s *TaskStore) RunningByClient() map[string]int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	counts := make(map[string]int)
	for _, t := range s.tasks {
		if t.Status == StatusRunning {
			counts[t.ClientID]++
		}
	}
	return counts
}

func (s *TaskStore) publishLocked(requestID string, ev Event) {
	for _, ch := range s.subs[requestID] {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (s *TaskStore) evictLocked() {
	if len(s.order) <= maxTasks {
		return
	}
	kept := s.order[:0]
	excess := len(s.order) - maxTasks
	for _, id := range s.order {
		t, ok := s.tasks[id]
		if !ok {
			continue
		}
		if excess > 0 && t.Status != StatusRunning {
			delete(s.tasks, id)
			excess--
			continue
		}
		kept = append(kept, id)
	}
	s.order = kept
}
