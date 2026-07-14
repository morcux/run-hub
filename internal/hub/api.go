package hub

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"
)

const defaultTaskTimeout = 5 * time.Minute

type APIHandler struct {
	registry *Registry
	store    *TaskStore
}

func NewAPIHandler(registry *Registry, store *TaskStore) *APIHandler {
	return &APIHandler{registry: registry, store: store}
}

// Routes returns the hub's HTTP endpoints:
//
//	GET  /run                    submit a task and stream its output (curl-friendly SSE)
//	POST /api/run                submit a task, returns {"requestId": ...}
//	GET  /api/workers            connected workers
//	GET  /api/tasks?limit=N      recent tasks, newest first
//	GET  /api/tasks/{id}         one task with its logs
//	GET  /api/tasks/{id}/events  task output as SSE: history replay, then live
func (ah *APIHandler) Routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /run", ah.handleRunSSE)
	mux.HandleFunc("POST /api/run", ah.handleRun)
	mux.HandleFunc("GET /api/workers", ah.handleWorkers)
	mux.HandleFunc("GET /api/tasks", ah.handleTasks)
	mux.HandleFunc("GET /api/tasks/{id}", ah.handleTask)
	mux.HandleFunc("GET /api/tasks/{id}/events", ah.handleTaskEvents)
	return mux
}

func newRequestID() string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		panic(err) // crypto/rand never fails on supported platforms
	}
	return "req-" + hex.EncodeToString(b)
}

func (ah *APIHandler) startTask(clientID, action, payload string, timeout time.Duration) (string, error) {
	conn, ok := ah.registry.GetConnection(clientID)
	if !ok {
		return "", errWorkerNotConnected
	}

	requestID := newRequestID()
	ah.store.Start(requestID, clientID, action, payload)
	if err := conn.SendTask(requestID, action, payload, int64(timeout/time.Second)); err != nil {
		ah.store.Fail(clientID, requestID, "failed to send task to worker")
		return "", fmt.Errorf("send task: %w", err)
	}
	return requestID, nil
}

var errWorkerNotConnected = fmt.Errorf("worker not connected")

func (ah *APIHandler) handleRun(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ClientID   string `json:"clientId"`
		Action     string `json:"action"`
		Payload    string `json:"payload"`
		TimeoutSec int64  `json:"timeoutSec"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if req.ClientID == "" || req.Action == "" {
		httpError(w, http.StatusBadRequest, "clientId and action are required")
		return
	}
	timeout := defaultTaskTimeout
	if req.TimeoutSec > 0 {
		timeout = time.Duration(req.TimeoutSec) * time.Second
	}

	requestID, err := ah.startTask(req.ClientID, req.Action, req.Payload, timeout)
	if err == errWorkerNotConnected {
		httpError(w, http.StatusNotFound, "worker not connected")
		return
	}
	if err != nil {
		httpError(w, http.StatusInternalServerError, "failed to send task to worker")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"requestId": requestID})
}

func (ah *APIHandler) handleWorkers(w http.ResponseWriter, r *http.Request) {
	workers := ah.registry.List()
	running := ah.store.RunningByClient()
	for i := range workers {
		workers[i].RunningTasks = running[workers[i].ClientID]
	}
	writeJSON(w, http.StatusOK, workers)
}

func (ah *APIHandler) handleTasks(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			httpError(w, http.StatusBadRequest, "limit must be a positive integer")
			return
		}
		limit = n
	}
	writeJSON(w, http.StatusOK, ah.store.List(limit))
}

func (ah *APIHandler) handleTask(w http.ResponseWriter, r *http.Request) {
	record, logs, ok := ah.store.Get(r.PathValue("id"))
	if !ok {
		httpError(w, http.StatusNotFound, "task not found")
		return
	}
	writeJSON(w, http.StatusOK, struct {
		TaskRecord
		Logs []LogEntry `json:"logs"`
	}{record, logs})
}

func (ah *APIHandler) handleTaskEvents(w http.ResponseWriter, r *http.Request) {
	history, events, cancel, ok := ah.store.Subscribe(r.PathValue("id"))
	if !ok {
		httpError(w, http.StatusNotFound, "task not found")
		return
	}
	defer cancel()
	ah.streamSSE(w, r, history, events)
}

func (ah *APIHandler) handleRunSSE(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	clientID, action := q.Get("clientId"), q.Get("action")
	if clientID == "" || action == "" {
		httpError(w, http.StatusBadRequest, "clientId and action are required")
		return
	}
	timeout := defaultTaskTimeout
	if raw := q.Get("timeoutSec"); raw != "" {
		sec, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || sec <= 0 {
			httpError(w, http.StatusBadRequest, "timeoutSec must be a positive integer")
			return
		}
		timeout = time.Duration(sec) * time.Second
	}

	requestID, err := ah.startTask(clientID, action, q.Get("payload"), timeout)
	if err == errWorkerNotConnected {
		httpError(w, http.StatusNotFound, "worker not connected")
		return
	}
	if err != nil {
		httpError(w, http.StatusInternalServerError, "failed to send task to worker")
		return
	}

	history, events, cancel, ok := ah.store.Subscribe(requestID)
	if !ok {
		httpError(w, http.StatusInternalServerError, "task vanished")
		return
	}
	defer cancel()
	ah.streamSSE(w, r, history, events)
}

func (ah *APIHandler) streamSSE(w http.ResponseWriter, r *http.Request, history []Event, events <-chan Event) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		httpError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	for _, ev := range history {
		writeSSE(w, flusher, ev)
	}

	ctx := r.Context()
	for {
		select {
		case ev, ok := <-events:
			if !ok {
				return
			}
			writeSSE(w, flusher, ev)
		case <-ctx.Done():
			return
		}
	}
}

func writeSSE(w http.ResponseWriter, flusher http.Flusher, ev Event) {
	data, err := json.Marshal(ev)
	if err != nil {
		slog.Error("failed to marshal SSE event", "error", err)
		return
	}
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, data)
	flusher.Flush()
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Error("failed to encode JSON response", "error", err)
	}
}

func httpError(w http.ResponseWriter, code int, message string) {
	writeJSON(w, code, map[string]string{"error": message})
}
