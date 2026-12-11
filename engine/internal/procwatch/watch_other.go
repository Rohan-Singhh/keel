//go:build !windows

package procwatch

import (
	"context"
	"errors"
	"os"
	"syscall"
	"time"
)

// startPPID is this process's parent when it started.
var startPPID = os.Getppid()

// wait polls, since Unix can only wait for its own children. pid is gone
// when signal 0 fails with ESRCH (EPERM: exists, not ours, so alive), or,
// when pid is our parent, once we have been re-parented (its pid may since
// have been reused by another process).
func wait(ctx context.Context, pid int) {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
			return
		}
		if pid == startPPID && os.Getppid() != startPPID {
			return
		}
	}
}
