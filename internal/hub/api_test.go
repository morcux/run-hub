package hub

import (
	"encoding/json"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
)

func newTestAPI() (*APIHandler, *TaskStore) {
	store := NewTaskStore()
	return NewAPIHandler(NewRegistry(), store), store
}

func TestAPITasksListAndDetail(t *testing.T) {
	api, store := newTestAPI()
	store.Start("req-1", "w1", "run", "echo hi")
	store.AppendLog("w1", "req-1", "stdout", "hi")
	store.Complete("w1", "req-1", 0, "done")
	store.Start("req-2", "w1", "run", "sleep 60")

	srv := httptest.NewServer(api.Routes())
	defer srv.Close()

	res, err := srv.Client().Get(srv.URL + "/api/tasks")
	if err != nil {
		t.Fatal(err)
	}
	var tasks []TaskRecord
	json.NewDecoder(res.Body).Decode(&tasks)
	res.Body.Close()
	if len(tasks) != 2 || tasks[0].RequestID != "req-2" {
		t.Errorf("tasks = %+v, want 2 tasks newest first", tasks)
	}

	res, _ = srv.Client().Get(srv.URL + "/api/tasks/req-1")
	var detail struct {
		TaskRecord
		Logs []LogEntry `json:"logs"`
	}
	json.NewDecoder(res.Body).Decode(&detail)
	res.Body.Close()
	if detail.Status != StatusSucceeded || len(detail.Logs) != 1 {
		t.Errorf("detail = %+v, want succeeded with 1 log", detail)
	}

	res, _ = srv.Client().Get(srv.URL + "/api/tasks/unknown")
	if res.StatusCode != 404 {
		t.Errorf("unknown task status = %d, want 404", res.StatusCode)
	}
	res.Body.Close()

	res, _ = srv.Client().Get(srv.URL + "/api/tasks?limit=abc")
	if res.StatusCode != 400 {
		t.Errorf("bad limit status = %d, want 400", res.StatusCode)
	}
	res.Body.Close()
}

func TestAPIRunRejectsUnknownWorker(t *testing.T) {
	api, _ := newTestAPI()
	srv := httptest.NewServer(api.Routes())
	defer srv.Close()

	res, err := srv.Client().Post(srv.URL+"/api/run", "application/json",
		strings.NewReader(`{"clientId":"ghost","action":"run","payload":"echo hi"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 404 {
		t.Errorf("status = %d, want 404 for unconnected worker", res.StatusCode)
	}
}

func TestAPIWorkersEmpty(t *testing.T) {
	api, _ := newTestAPI()
	srv := httptest.NewServer(api.Routes())
	defer srv.Close()

	res, err := srv.Client().Get(srv.URL + "/api/workers")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	if strings.TrimSpace(string(body)) != "[]" {
		t.Errorf("workers = %q, want empty JSON array (not null)", body)
	}
}

// The events endpoint must replay a finished task's history as SSE and
// terminate the response.
func TestAPITaskEventsReplay(t *testing.T) {
	api, store := newTestAPI()
	store.Start("req-1", "w1", "run", "")
	store.AppendLog("w1", "req-1", "stdout", "line-1")
	store.Complete("w1", "req-1", 2, "exit status 2")

	srv := httptest.NewServer(api.Routes())
	defer srv.Close()

	res, err := srv.Client().Get(srv.URL + "/api/tasks/req-1/events")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()

	if ct := res.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Errorf("Content-Type = %q, want text/event-stream", ct)
	}
	body, _ := io.ReadAll(res.Body) // must not hang: channel starts closed
	text := string(body)
	if !strings.Contains(text, "event: log") || !strings.Contains(text, `"text":"line-1"`) {
		t.Errorf("body missing log replay:\n%s", text)
	}
	if !strings.Contains(text, "event: result") || !strings.Contains(text, `"exitCode":2`) {
		t.Errorf("body missing terminal result:\n%s", text)
	}
}
