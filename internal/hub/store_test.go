package hub

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestTaskLifecycle(t *testing.T) {
	s := NewTaskStore()
	s.Start("req-1", "w1", "run", "echo hi")

	tasks := s.List(0)
	if len(tasks) != 1 || tasks[0].Status != StatusRunning {
		t.Fatalf("expected one running task, got %+v", tasks)
	}

	s.AppendLog("w1", "req-1", "stdout", "hi")
	s.AppendLog("w1", "req-1", "stderr", "warn")
	s.Complete("w1", "req-1", 0, "done")

	rec, logs, ok := s.Get("req-1")
	if !ok {
		t.Fatal("task not found")
	}
	if rec.Status != StatusSucceeded {
		t.Errorf("status = %q, want %q", rec.Status, StatusSucceeded)
	}
	if rec.ExitCode == nil || *rec.ExitCode != 0 {
		t.Errorf("exitCode = %v, want 0", rec.ExitCode)
	}
	if rec.FinishedAt == nil {
		t.Error("finishedAt not set")
	}
	if len(logs) != 2 || logs[0].Text != "hi" || logs[1].Stream != "stderr" {
		t.Errorf("unexpected logs: %+v", logs)
	}

	// Terminal states are final: late messages must be ignored.
	s.AppendLog("w1", "req-1", "stdout", "late")
	s.Complete("w1", "req-1", 3, "again")
	rec, logs, _ = s.Get("req-1")
	if len(logs) != 2 || *rec.ExitCode != 0 {
		t.Errorf("finished task was mutated: logs=%d exit=%v", len(logs), *rec.ExitCode)
	}
}

func TestStatusMapping(t *testing.T) {
	s := NewTaskStore()

	s.Start("ok", "w", "run", "")
	s.Complete("w", "ok", 0, "")
	s.Start("bad", "w", "run", "")
	s.Complete("w", "bad", 3, "exit status 3")
	s.Start("err", "w", "run", "")
	s.Fail("w", "err", "boom")

	for id, want := range map[string]string{"ok": StatusSucceeded, "bad": StatusFailed, "err": StatusError} {
		if rec, _, _ := s.Get(id); rec.Status != want {
			t.Errorf("task %s: status = %q, want %q", id, rec.Status, want)
		}
	}
}

func TestOwnershipEnforced(t *testing.T) {
	s := NewTaskStore()
	s.Start("req-1", "owner", "run", "")

	s.AppendLog("intruder", "req-1", "stdout", "hijack")
	s.Complete("intruder", "req-1", 0, "hijacked")

	rec, logs, _ := s.Get("req-1")
	if len(logs) != 0 {
		t.Errorf("intruder log was recorded: %+v", logs)
	}
	if rec.Status != StatusRunning {
		t.Errorf("intruder completed the task: status = %q", rec.Status)
	}

	s.Fail("intruder", "req-1", "hijack-fail")
	if rec, _, _ := s.Get("req-1"); rec.Status != StatusRunning {
		t.Errorf("intruder failed the task: status = %q", rec.Status)
	}
}

func TestSubscribeLive(t *testing.T) {
	s := NewTaskStore()
	s.Start("req-1", "w1", "run", "")
	s.AppendLog("w1", "req-1", "stdout", "before-subscribe")

	history, events, cancel, ok := s.Subscribe("req-1")
	if !ok {
		t.Fatal("subscribe failed")
	}
	defer cancel()

	if len(history) != 1 || history[0].Text != "before-subscribe" {
		t.Fatalf("history = %+v, want the pre-subscribe line", history)
	}

	s.AppendLog("w1", "req-1", "stdout", "live-line")
	s.Complete("w1", "req-1", 0, "done")

	var got []Event
	for ev := range events {
		got = append(got, ev)
	}
	if len(got) != 2 {
		t.Fatalf("got %d events, want 2 (log + result): %+v", len(got), got)
	}
	if got[0].Type != "log" || got[0].Text != "live-line" {
		t.Errorf("first event = %+v, want live log", got[0])
	}
	if got[1].Type != "result" || got[1].ExitCode == nil || *got[1].ExitCode != 0 {
		t.Errorf("terminal event = %+v, want result with exit 0", got[1])
	}
}

func TestSubscribeFinishedReplaysTerminal(t *testing.T) {
	s := NewTaskStore()
	s.Start("req-1", "w1", "run", "")
	s.AppendLog("w1", "req-1", "stdout", "line")
	s.Fail("w1", "req-1", "boom")

	history, events, cancel, ok := s.Subscribe("req-1")
	if !ok {
		t.Fatal("subscribe failed")
	}
	defer cancel()

	if len(history) != 2 || history[1].Type != "error" || history[1].Text != "boom" {
		t.Fatalf("history = %+v, want log + terminal error", history)
	}
	if _, open := <-events; open {
		t.Error("events channel for a finished task must start closed")
	}
}

func TestSubscribeCancel(t *testing.T) {
	s := NewTaskStore()
	s.Start("req-1", "w1", "run", "")

	_, events, cancel, _ := s.Subscribe("req-1")
	cancel()
	cancel() // double cancel must be safe

	if _, open := <-events; open {
		t.Error("channel must be closed after cancel")
	}

	// Publishing after cancel must not panic on the closed channel.
	s.AppendLog("w1", "req-1", "stdout", "after-cancel")
	s.Complete("w1", "req-1", 0, "done")
}

func TestFailRunningForClient(t *testing.T) {
	s := NewTaskStore()
	s.Start("mine", "w1", "run", "")
	s.Start("other", "w2", "run", "")

	_, events, cancel, _ := s.Subscribe("mine")
	defer cancel()

	s.FailRunningForClient("w1")

	if rec, _, _ := s.Get("mine"); rec.Status != StatusError {
		t.Errorf("w1 task status = %q, want %q", rec.Status, StatusError)
	}
	if rec, _, _ := s.Get("other"); rec.Status != StatusRunning {
		t.Errorf("w2 task status = %q, must stay running", rec.Status)
	}

	ev, open := <-events
	if !open || ev.Type != "error" {
		t.Errorf("subscriber got %+v (open=%v), want error event", ev, open)
	}
}

func TestSlowSubscriberDoesNotBlock(t *testing.T) {
	s := NewTaskStore()
	s.Start("req-1", "w1", "run", "")

	_, events, cancel, _ := s.Subscribe("req-1")
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 1000; i++ { // far beyond the subscriber buffer
			s.AppendLog("w1", "req-1", "stdout", "line")
		}
		s.Complete("w1", "req-1", 0, "done")
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("producer blocked on a slow subscriber")
	}

	// The channel must still terminate for the slow consumer.
	for range events {
	}
	if rec, _, _ := s.Get("req-1"); rec.LogCount != 1000 {
		t.Errorf("logCount = %d, want 1000", rec.LogCount)
	}
}

func TestEvictionKeepsCapAndRunning(t *testing.T) {
	s := NewTaskStore()
	for i := 0; i < maxTasks+50; i++ {
		id := fmt.Sprintf("req-%d", i)
		s.Start(id, "w1", "run", "")
		s.Complete("w1", id, 0, "")
	}

	if n := len(s.List(0)); n != maxTasks {
		t.Errorf("stored tasks = %d, want %d", n, maxTasks)
	}
	if _, _, ok := s.Get("req-0"); ok {
		t.Error("oldest task should have been evicted")
	}
	if _, _, ok := s.Get(fmt.Sprintf("req-%d", maxTasks+49)); !ok {
		t.Error("newest task must be kept")
	}
}

func TestListNewestFirstWithLimit(t *testing.T) {
	s := NewTaskStore()
	for i := 0; i < 5; i++ {
		s.Start(fmt.Sprintf("req-%d", i), "w1", "run", "")
	}

	got := s.List(2)
	if len(got) != 2 || got[0].RequestID != "req-4" || got[1].RequestID != "req-3" {
		t.Errorf("List(2) = %+v, want req-4 then req-3", got)
	}
}

// TestConcurrentStress exists to run under -race: producers, subscribers
// and finishers all hammer the same tasks.
func TestConcurrentStress(t *testing.T) {
	s := NewTaskStore()
	var wg sync.WaitGroup

	for i := 0; i < 20; i++ {
		id := fmt.Sprintf("req-%d", i)
		s.Start(id, "w1", "run", "")

		wg.Add(4)
		go func() { // producer
			defer wg.Done()
			for j := 0; j < 200; j++ {
				s.AppendLog("w1", id, "stdout", "line")
			}
		}()
		go func() { // subscriber that drains until close
			defer wg.Done()
			_, events, cancel, ok := s.Subscribe(id)
			if !ok {
				return
			}
			defer cancel()
			for range events {
			}
		}()
		go func() { // subscriber that cancels mid-flight
			defer wg.Done()
			_, _, cancel, ok := s.Subscribe(id)
			if ok {
				cancel()
			}
		}()
		go func() { // finisher
			defer wg.Done()
			s.Complete("w1", id, 0, "done")
		}()
	}

	wg.Wait()

	for i := 0; i < 20; i++ {
		if rec, _, _ := s.Get(fmt.Sprintf("req-%d", i)); rec.Status != StatusSucceeded {
			t.Errorf("task %d status = %q, want succeeded", i, rec.Status)
		}
	}
}
