package procwatch

import (
	"context"
	"os"
)

// wait waits on the process handle: on Windows anyone may wait for any
// process, not only its parent.
func wait(ctx context.Context, pid int) {
	p, err := os.FindProcess(pid)
	if err != nil {
		return // already gone
	}
	exited := make(chan struct{})
	go func() {
		p.Wait()
		close(exited)
	}()
	select {
	case <-exited:
	case <-ctx.Done():
	}
}
