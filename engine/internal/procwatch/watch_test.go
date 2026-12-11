package procwatch

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"
)

func TestReturnsWhenTheProcessExits(t *testing.T) {
	// A copy of this test binary that runs no tests and exits.
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	go cmd.Wait() // reap it, as its real parent would
	done := make(chan struct{})
	go func() {
		Wait(context.Background(), pid)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Wait did not return after the process exited")
	}
}

func TestKeepsWaitingWhileTheProcessLives(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 1200*time.Millisecond)
	defer cancel()
	start := time.Now()
	Wait(ctx, os.Getpid()) // this process: alive until ctx ends
	if time.Since(start) < time.Second {
		t.Fatal("Wait returned while the process was alive")
	}
}

func TestWaitWithNoPidNeverReturnsBeforeCtx(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	Wait(ctx, 0)
	if time.Since(start) < 90*time.Millisecond {
		t.Fatal("Wait(0) returned early")
	}
}
