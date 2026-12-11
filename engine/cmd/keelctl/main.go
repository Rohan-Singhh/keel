// Command keelctl inspects and measures a Keel data directory, and talks to
// a running node.
//
//	keelctl log dump <dir>
//	keelctl bench <dir> [-n 20000] [-writers 64] [-nosync]
//	keelctl recover <dir>
//	keelctl submit [-addr URL] [-key K] [-max-attempts N] [-delay D] <queue> <payload-json>
//	keelctl status [-addr URL] [<job-id>]
//
// <dir> is a store directory; its log lives in <dir>/wal. URL defaults to
// http://127.0.0.1:7070. The node commands are in node.go.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/store"
	"github.com/Rohan-Singhh/keel/engine/internal/wal"
)

const usage = `usage:
  keelctl log dump <dir>
  keelctl bench <dir> [-n 20000] [-writers 64] [-nosync]
  keelctl recover <dir>
  keelctl submit [-addr URL] [-key K] [-max-attempts N] [-delay D] <queue> <payload-json>
  keelctl status [-addr URL] [<job-id>]`

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "keelctl:", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	switch {
	case len(args) == 3 && args[0] == "log" && args[1] == "dump":
		return dump(args[2], out)
	case len(args) >= 2 && args[0] == "bench":
		return bench(args[1], args[2:], out)
	case len(args) == 2 && args[0] == "recover":
		return recoverTime(args[1], out)
	case len(args) >= 1 && args[0] == "submit":
		return submit(args[1:], out)
	case len(args) >= 1 && args[0] == "status":
		return status(args[1:], out)
	default:
		return errors.New(usage)
	}
}

// dump prints every record of the log: index, a tab, the record as stored.
func dump(dir string, out io.Writer) error {
	walDir := filepath.Join(dir, "wal")
	if _, err := os.Stat(walDir); err != nil {
		return fmt.Errorf("no log at %s: %w", walDir, err)
	}
	l, err := wal.Open(walDir, wal.Options{})
	if err != nil {
		return err
	}
	defer l.Close()
	return l.Replay(func(index uint64, payload []byte) error {
		_, err := fmt.Fprintf(out, "%d\t%s\n", index, payload)
		return err
	})
}

// bench commits n job_submitted events from many goroutines and prints
// throughput.
func bench(dir string, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	n := fs.Int("n", 20000, "jobs to commit")
	writers := fs.Int("writers", 64, "concurrent committers")
	noSync := fs.Bool("nosync", false, "skip disk sync (not durable)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *n <= 0 || *writers <= 0 {
		return errors.New("-n and -writers must be positive")
	}

	s, err := store.Open(dir, store.Options{WAL: wal.Options{NoSync: *noSync}})
	if err != nil {
		return err
	}
	defer s.Close()

	payload := json.RawMessage(`{"order":1042,"amount":4999}`)
	var wg sync.WaitGroup
	errs := make(chan error, *writers)
	start := time.Now()
	for w := 0; w < *writers; w++ {
		count := *n / *writers
		if w < *n%*writers {
			count++
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < count; i++ {
				e := store.Event{Type: store.EventJobSubmitted, ID: store.NewID(), Queue: "bench", Payload: payload, At: time.Now().UnixMilli()}
				if _, err := s.Commit(e); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	close(errs)
	if err := <-errs; err != nil {
		return err
	}

	fmt.Fprintf(out, "jobs     %d\nwriters  %d\nsync     %v\nseconds  %.3f\njobs/s   %.0f\n",
		*n, *writers, !*noSync, elapsed.Seconds(), float64(*n)/elapsed.Seconds())
	return nil
}

// recoverTime opens the store in dir the way keeld does at start (read
// every record, check its length and checksum, apply it) and prints how
// long that took. The PRD target is 1,000,000 records in under 5 s.
func recoverTime(dir string, out io.Writer) error {
	walDir := filepath.Join(dir, "wal")
	entries, err := os.ReadDir(walDir)
	if err != nil {
		return fmt.Errorf("no log at %s: %w", walDir, err)
	}
	var bytes int64
	for _, e := range entries {
		if info, err := e.Info(); err == nil && !e.IsDir() {
			bytes += info.Size()
		}
	}
	start := time.Now()
	s, err := store.Open(dir, store.Options{})
	if err != nil {
		return err
	}
	elapsed := time.Since(start)
	n := s.Applied()
	if err := s.Close(); err != nil {
		return err
	}
	fmt.Fprintf(out, "records  %d\nlog MB   %.1f\nseconds  %.3f\nrecords/s %.0f\n",
		n, float64(bytes)/(1<<20), elapsed.Seconds(), float64(n)/elapsed.Seconds())
	return nil
}
