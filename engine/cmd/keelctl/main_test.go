package main

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Rohan-Singhh/keel/engine/internal/api"
	"github.com/Rohan-Singhh/keel/engine/internal/queue"
	"github.com/Rohan-Singhh/keel/engine/internal/store"
	"github.com/Rohan-Singhh/keel/engine/internal/wal"
	"github.com/Rohan-Singhh/keel/engine/internal/workflow"
)

// testNode serves the real API from a temp store.
func testNode(t *testing.T) string {
	t.Helper()
	st, err := store.Open(t.TempDir(), store.Options{WAL: wal.Options{NoSync: true}})
	if err != nil {
		t.Fatal(err)
	}
	svc := queue.New(st, queue.Options{})
	wf := workflow.New(st, workflow.Options{})
	ts := httptest.NewServer(api.New(api.Config{Queue: svc, Workflow: wf, Store: st, NodeID: "n1"}))
	t.Cleanup(func() { ts.Close(); wf.Close(); svc.Close(); st.Close() })
	return ts.URL
}

func TestSubmitThenStatus(t *testing.T) {
	addr := testNode(t)
	var out bytes.Buffer
	if err := run([]string{"submit", "-addr", addr, "-key", "k1", "-max-attempts", "3", "emails", `{"to":"a@b"}`}, &out); err != nil {
		t.Fatalf("submit: %v", err)
	}
	var sub struct {
		Job struct {
			ID          string `json:"id"`
			MaxAttempts int    `json:"max_attempts"`
		} `json:"job"`
	}
	if err := json.Unmarshal(out.Bytes(), &sub); err != nil || sub.Job.ID == "" || sub.Job.MaxAttempts != 3 {
		t.Fatalf("submit printed %q (%v)", out.String(), err)
	}

	out.Reset()
	if err := run([]string{"status", "-addr", addr, sub.Job.ID}, &out); err != nil {
		t.Fatalf("status <id>: %v", err)
	}
	if !strings.Contains(out.String(), `"status": "pending"`) {
		t.Fatalf("status <id> printed %q", out.String())
	}

	out.Reset()
	if err := run([]string{"status", "-addr", addr}, &out); err != nil {
		t.Fatalf("status: %v", err)
	}
	if !strings.Contains(out.String(), `"emails"`) {
		t.Fatalf("status printed %q", out.String())
	}
}

func TestServerErrorsBecomeErrors(t *testing.T) {
	addr := testNode(t)
	err := run([]string{"status", "-addr", addr, "no-such-job"}, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "not_found") {
		t.Fatalf("err = %v, want one naming not_found", err)
	}
	if err := run([]string{"submit", "-addr", addr, "q", "{bad"}, &bytes.Buffer{}); err == nil {
		t.Fatal("bad payload accepted")
	}
}

// keelctl recover times store.Open (read, check and apply every record)
// and reports how many records it replayed.
func TestRecoverReportsRecordsReplayed(t *testing.T) {
	dir := t.TempDir()
	if err := run([]string{"bench", dir, "-n", "300", "-writers", "4", "-nosync"}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := run([]string{"recover", dir}, &out); err != nil {
		t.Fatalf("recover: %v", err)
	}
	if !strings.Contains(out.String(), "records  300\n") || !strings.Contains(out.String(), "records/s") {
		t.Fatalf("output:\n%s", out.String())
	}
	if err := run([]string{"recover", filepath.Join(dir, "missing")}, &bytes.Buffer{}); err == nil {
		t.Fatal("recover of a directory with no log should fail")
	}
}
