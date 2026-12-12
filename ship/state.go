// Package ship moves events from the outbox to sinks, tracking a separate
// offset per sink so a slow or broken sink delays only itself.
package ship

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/ako/mxadec/config"
)

// State is one sink's delivery progress, kept in .adc/state/<sink>.json.
type State struct {
	// Offset is the seq of the last event the sink is done with: shipped,
	// skipped by a filter, or moved to the dead-letter file.
	Offset        int64          `json:"offset"`
	LastShippedAt time.Time      `json:"last_shipped_at,omitempty"`
	LastError     string         `json:"last_error,omitempty"`
	LastErrorAt   time.Time      `json:"last_error_at,omitempty"`
	Failures      int            `json:"failures,omitempty"`
	NextAttempt   time.Time      `json:"next_attempt,omitempty"`
	Rejects       map[string]int `json:"rejects,omitempty"`
	Shipped       int64          `json:"shipped"`
	Skipped       int64          `json:"skipped"`
	Dead          int64          `json:"dead"`
}

func statePath(dir, sink string) string { return filepath.Join(dir, sink+".json") }

// LoadState reads a sink's state; a missing file is a fresh state.
func LoadState(dir, sink string) (*State, error) {
	b, err := os.ReadFile(statePath(dir, sink))
	if errors.Is(err, os.ErrNotExist) {
		return &State{}, nil
	}
	if err != nil {
		return nil, err
	}
	var s State
	if err := json.Unmarshal(b, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

// SaveState writes a sink's state atomically.
func SaveState(dir, sink string, s *State) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	p := statePath(dir, sink)
	tmp := p + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

// StateName is the state file name of a sink: its name, plus "@<worktree
// id>" for worktree-scoped sinks, which keep one offset per worktree.
func StateName(cfg *config.Config, sc *config.Sink) (string, error) {
	if !sc.WorktreeScoped() {
		return sc.Name, nil
	}
	id, err := cfg.WorktreeID()
	if err != nil {
		return "", err
	}
	return sc.Name + "@" + id, nil
}

// LoadSinkState reads the state of sc as seen from this worktree.
func LoadSinkState(cfg *config.Config, sc *config.Sink) (*State, error) {
	n, err := StateName(cfg, sc)
	if err != nil {
		return nil, err
	}
	return LoadState(cfg.StateDir(), n)
}

// SaveSinkState writes the state of sc as seen from this worktree.
func SaveSinkState(cfg *config.Config, sc *config.Sink, st *State) error {
	n, err := StateName(cfg, sc)
	if err != nil {
		return err
	}
	return SaveState(cfg.StateDir(), n, st)
}
