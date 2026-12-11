package main

import (
	"context"
	"os"
)

// watchParent returns when process ppid exits or ctx ends. On Windows a
// process handle can be waited on by anyone, not only by the parent.
func watchParent(ctx context.Context, ppid int) {
	p, err := os.FindProcess(ppid)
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
