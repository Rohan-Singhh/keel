//go:build !windows

package main

import (
	"context"
	"errors"
	"os"
	"syscall"
	"time"
)

// watchParent returns when process ppid exits or ctx ends. Unix cannot
// wait for a process that is not its child, so it polls: the parent is
// gone when signal 0 says ESRCH (EPERM means it exists but is not ours,
// so alive) or when this process was re-parented.
func watchParent(ctx context.Context, ppid int) {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if err := syscall.Kill(ppid, 0); errors.Is(err, syscall.ESRCH) {
			return
		}
		if os.Getppid() != ppid && os.Getppid() == 1 {
			return
		}
	}
}
