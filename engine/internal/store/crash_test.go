package store

import (
	"bufio"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"
)

// The crash test runs this test binary a second time as a child process.
// The child commits jobs as fast as it can and prints each job id only after
// Commit returned: a printed id is an acknowledged job. The parent kills the
// child without warning (TerminateProcess on Windows, SIGKILL elsewhere),
// reopens the store, and checks every printed id is there.

const crashChildEnv = "KEEL_CRASH_CHILD"

func TestMain(m *testing.M) {
	if dir := os.Getenv(crashChildEnv); dir != "" {
		crashChild(dir) // never returns
	}
	os.Exit(m.Run())
}

func crashChild(dir string) {
	s, err := Open(dir, Options{}) // real syncs
	if err != nil {
		fmt.Fprintln(os.Stderr, "child open:", err)
		os.Exit(2)
	}
	var out sync.Mutex
	for g := 0; g < 8; g++ {
		go func() {
			for {
				id := NewID()
				if _, err := s.Commit(Event{Type: EventJobSubmitted, ID: id, Queue: "crash", At: time.Now().UnixMilli()}); err != nil {
					fmt.Fprintln(os.Stderr, "child commit:", err)
					os.Exit(3)
				}
				out.Lock()
				fmt.Fprintln(os.Stdout, id) // os.Stdout is unbuffered
				out.Unlock()
			}
		}()
	}
	select {}
}

func TestCrashNoAckedLoss(t *testing.T) {
	rounds := 10
	if testing.Short() {
		rounds = 5
	}
	dir := t.TempDir()
	acked := map[string]bool{} // every id acknowledged in any round so far

	for round := 1; round <= rounds; round++ {
		roundAcked := runAndKillChild(t, dir)
		if len(roundAcked) == 0 {
			t.Fatalf("round %d: child acknowledged nothing before it was killed", round)
		}
		for _, id := range roundAcked {
			acked[id] = true
		}

		s, err := Open(dir, Options{})
		if err != nil {
			t.Fatalf("round %d: reopen after kill: %v", round, err)
		}
		missing := 0
		for id := range acked {
			if _, ok := s.Job(id); !ok {
				missing++
				if missing <= 3 {
					t.Errorf("round %d: acknowledged job %s missing after kill", round, id)
				}
			}
		}
		inStore := s.Counts()[StatusPending]
		s.Close()
		t.Logf("round %d: acked this round=%d, acked total=%d, in store=%d, missing=%d",
			round, len(roundAcked), len(acked), inStore, missing)
		if missing > 0 {
			t.FailNow()
		}
	}
}

// runAndKillChild starts a child on dir, lets it run until its first
// acknowledgement plus a random 50-400 ms, kills it, and returns every id it
// acknowledged.
func runAndKillChild(t *testing.T, dir string) []string {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), crashChildEnv+"="+dir)
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	first := make(chan struct{})
	lines := make(chan []string)
	go func() {
		var ids []string
		r := bufio.NewReader(stdout)
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				break // a last line without '\n' was cut off mid-print: not acknowledged
			}
			ids = append(ids, strings.TrimSpace(line))
			if len(ids) == 1 {
				close(first)
			}
		}
		lines <- ids
	}()

	select {
	case <-first:
	case <-time.After(30 * time.Second):
		cmd.Process.Kill()
		t.Fatal("child never acknowledged a job")
	}
	time.Sleep(time.Duration(50+rand.Intn(350)) * time.Millisecond)
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	ids := <-lines // pipe hits EOF once the child is dead
	cmd.Wait()
	return ids
}
