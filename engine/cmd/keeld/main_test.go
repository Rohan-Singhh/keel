package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

// lineWriter hands each Write to a channel, so the test can read the
// "listening on" line.
type lineWriter chan string

func (w lineWriter) Write(p []byte) (int, error) {
	w <- string(p)
	return len(p), nil
}

// startNode runs keeld in-process on a free port and returns its URL and a
// stop function that waits for a clean exit.
func startNode(t *testing.T, dir string) (string, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	out := make(lineWriter, 4)
	exited := make(chan error, 1)
	go func() { exited <- run(ctx, []string{"-addr", "127.0.0.1:0", "-data", dir, "-nosync"}, out) }()
	var url string
	select {
	case line := <-out:
		url = strings.TrimSpace(strings.TrimPrefix(line, "keeld listening on "))
	case err := <-exited:
		t.Fatalf("keeld exited early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("keeld did not start")
	}
	return url, func() {
		cancel()
		select {
		case err := <-exited:
			if err != nil {
				t.Fatalf("keeld exit: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("keeld did not stop")
		}
	}
}

func TestNodeServesAndKeepsJobsAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	url, stop := startNode(t, dir)

	// An open event stream must not stop the node from shutting down.
	stream, err := http.Get(url + "/v1/events")
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Body.Close()

	res, err := http.Post(url+"/v1/jobs", "application/json", strings.NewReader(`{"queue":"q","payload":42}`))
	if err != nil {
		t.Fatal(err)
	}
	var sub struct{ Job struct{ ID string } }
	json.NewDecoder(res.Body).Decode(&sub)
	res.Body.Close()
	if res.StatusCode != 201 || sub.Job.ID == "" {
		t.Fatalf("submit: %d %+v", res.StatusCode, sub)
	}
	stop()

	url, stop = startNode(t, dir)
	defer stop()
	res, err = http.Get(url + "/v1/jobs/" + sub.Job.ID)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("job missing after restart: %d", res.StatusCode)
	}
}

func TestBadFlags(t *testing.T) {
	if err := run(context.Background(), []string{"-retry-base", "-1s"}, lineWriter(make(chan string, 1))); err == nil {
		t.Fatal("negative -retry-base accepted")
	}
}
