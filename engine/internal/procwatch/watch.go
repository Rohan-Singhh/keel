// Package procwatch tells a process when another process (its parent) has
// exited, so supervised programs never outlive their supervisor.
//
// Why it is needed: a program killed outright (Task Manager, kill -9, a
// crashed terminal) runs no cleanup and sends its children nothing, on
// Windows least of all. Each child watches the supervisor's pid instead.
//
// What it must never do: report a process as gone while it exists. On
// Unix, signal 0 failing with EPERM means "exists, not yours": alive.
package procwatch

import "context"

// Wait returns when process pid exits or ctx ends, whichever is first.
// pid <= 0 means no process to watch: it waits for ctx.
func Wait(ctx context.Context, pid int) {
	if pid <= 0 {
		<-ctx.Done()
		return
	}
	wait(ctx, pid)
}

// Done returns a channel closed when process pid exits or ctx ends.
func Done(ctx context.Context, pid int) <-chan struct{} {
	ch := make(chan struct{})
	go func() {
		Wait(ctx, pid)
		close(ch)
	}()
	return ch
}
