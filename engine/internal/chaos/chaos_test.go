package chaos

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestBlockAndHeal(t *testing.T) {
	s := New()
	if s.Blocked("n2") {
		t.Fatal("nothing is blocked at first")
	}
	s.Block("n2")
	s.Block("n3") // adds: a node can be cut from several peers
	if !s.Blocked("n2") || !s.Blocked("n3") || s.Blocked("n1") {
		t.Fatalf("blocked: %v", s.BlockedPeers())
	}
	s.Heal("n2")
	if s.Blocked("n2") || !s.Blocked("n3") {
		t.Fatalf("healing one peer: %v", s.BlockedPeers())
	}
	s.Heal()
	if len(s.BlockedPeers()) != 0 {
		t.Fatalf("heal with no peers clears all: %v", s.BlockedPeers())
	}
}

func TestDiskDelay(t *testing.T) {
	s := New()
	if s.DiskDelay() != 0 {
		t.Fatal("no delay at first")
	}
	s.SetDiskDelay(200 * time.Millisecond)
	if s.DiskDelay() != 200*time.Millisecond {
		t.Fatal(s.DiskDelay())
	}
}

func post(t *testing.T, h http.Handler, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", path, strings.NewReader(body)))
	return w
}

func TestLabEndpoints(t *testing.T) {
	s := New()
	h := Handler(s)
	if w := post(t, h, "/lab/partition", `{"peers":["n2","n3"]}`); w.Code != 200 {
		t.Fatalf("partition: %d %s", w.Code, w.Body)
	}
	if !s.Blocked("n2") || !s.Blocked("n3") {
		t.Fatal("partition did not block")
	}
	if w := post(t, h, "/lab/slow-disk", `{"ms":150}`); w.Code != 200 || s.DiskDelay() != 150*time.Millisecond {
		t.Fatalf("slow-disk: %d %v", w.Code, s.DiskDelay())
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/lab/chaos", nil))
	var got struct {
		Blocked     []string `json:"blocked"`
		DiskDelayMs int64    `json:"disk_delay_ms"`
	}
	json.NewDecoder(w.Body).Decode(&got)
	if len(got.Blocked) != 2 || got.DiskDelayMs != 150 {
		t.Fatalf("chaos view: %+v", got)
	}
	if w := post(t, h, "/lab/heal", `{"peers":["n2"]}`); w.Code != 200 || s.Blocked("n2") || !s.Blocked("n3") {
		t.Fatalf("heal one: %d", w.Code)
	}
	if w := post(t, h, "/lab/heal", ``); w.Code != 200 || s.Blocked("n3") {
		t.Fatalf("heal all: %d", w.Code)
	}
	if w := post(t, h, "/lab/slow-disk", `{"ms":-1}`); w.Code != 400 {
		t.Fatalf("negative delay: %d", w.Code)
	}
}
