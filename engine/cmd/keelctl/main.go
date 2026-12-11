// Command keelctl inspects and measures a Keel data directory.
//
//	keelctl log dump <dir>
//	keelctl bench <dir> [-n 20000] [-writers 64] [-nosync]
//
// <dir> is a store directory; its log lives in <dir>/wal.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Rohan-Singhh/keel/engine/internal/store"
	"github.com/Rohan-Singhh/keel/engine/internal/wal"
)

const usage = `usage:
  keelctl log dump <dir>
  keelctl bench <dir> [-n 20000] [-writers 64] [-nosync]`

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "keelctl:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	switch {
	case len(args) == 3 && args[0] == "log" && args[1] == "dump":
		return dump(args[2])
	case len(args) >= 2 && args[0] == "bench":
		return bench(args[1], args[2:])
	default:
		return errors.New(usage)
	}
}

// dump prints every record of the log: index, a tab, the record as stored.
func dump(dir string) error {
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
		_, err := fmt.Printf("%d\t%s\n", index, payload)
		return err
	})
}

// bench commits n job_submitted events from many goroutines and prints
// throughput.
func bench(dir string, args []string) error {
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

	fmt.Printf("jobs     %d\nwriters  %d\nsync     %v\nseconds  %.3f\njobs/s   %.0f\n",
		*n, *writers, !*noSync, elapsed.Seconds(), float64(*n)/elapsed.Seconds())
	return nil
}
