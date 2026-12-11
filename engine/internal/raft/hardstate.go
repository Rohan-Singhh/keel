package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
)

// hardStateFile holds currentTerm and votedFor (Figure 2's persistent
// state besides the log).
const hardStateFile = "state.json"

type hardState struct {
	Term uint64 `json:"term"`
	Vote string `json:"vote"`
}

// saveHardState replaces dir/state.json atomically: write a temp file,
// sync it, rename it over the old one, sync the directory. A crash at any
// point leaves either the old file or the new one, never a mix, because a
// rename within one directory is atomic. (The directory sync is skipped on
// Windows, which has no way to do it; see docs/LIMITS.md.)
func saveHardState(dir string, term uint64, vote string, noSync bool) error {
	b, err := json.Marshal(hardState{Term: term, Vote: vote})
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, hardStateFile+".tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if !noSync {
		if err := f.Sync(); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, hardStateFile)); err != nil {
		return err
	}
	if noSync || runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// loadHardState reads dir/state.json. A missing file is a brand new node
// (term 0, no vote). A file that does not parse is an error: guessing
// "term 0" could let the node vote twice in a term it already voted in.
// A leftover state.json.tmp is ignored; the next save overwrites it.
func loadHardState(dir string) (term uint64, vote string, err error) {
	b, err := os.ReadFile(filepath.Join(dir, hardStateFile))
	if errors.Is(err, fs.ErrNotExist) {
		return 0, "", nil
	}
	if err != nil {
		return 0, "", err
	}
	var hs hardState
	if err := json.Unmarshal(b, &hs); err != nil {
		return 0, "", fmt.Errorf("raft: %s is damaged: %w", filepath.Join(dir, hardStateFile), err)
	}
	return hs.Term, hs.Vote, nil
}
