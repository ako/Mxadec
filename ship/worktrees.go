package ship

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/ako/mxadec/config"
	"github.com/ako/mxadec/internal/gitinfo"
)

// Worktree is an entry of the registry of worktrees that ship from a
// shared outbox, kept in <outbox parent>/worktrees/<id>.json.
type Worktree struct {
	ID      string    `json:"id"`
	Root    string    `json:"root"`
	Branch  string    `json:"branch,omitempty"`
	Updated time.Time `json:"updated"`
	// Gone is set when listing: the worktree's directory no longer exists.
	Gone bool `json:"-"`
}

func worktreeDir(cfg *config.Config) string {
	return filepath.Join(filepath.Dir(cfg.OutboxDir()), "worktrees")
}

// RegisterWorktree records this worktree in the registry, so garbage
// collection knows whose per-worktree offsets still matter.
func RegisterWorktree(cfg *config.Config) error {
	id, err := cfg.WorktreeID()
	if err != nil {
		return err
	}
	w := Worktree{ID: id, Root: cfg.Root, Branch: gitinfo.Branch(cfg.Root), Updated: time.Now().UTC()}
	p := filepath.Join(worktreeDir(cfg), id+".json")
	if b, err := os.ReadFile(p); err == nil {
		var old Worktree
		if json.Unmarshal(b, &old) == nil && old.Root == w.Root && old.Branch == w.Branch &&
			time.Since(old.Updated) < time.Hour {
			return nil // fresh enough; skip the write
		}
	}
	if err := os.MkdirAll(worktreeDir(cfg), 0o755); err != nil {
		return err
	}
	b, _ := json.MarshalIndent(w, "", "  ")
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

// Worktrees lists registered worktrees, marking those whose directory is gone.
func Worktrees(cfg *config.Config) ([]Worktree, error) {
	ents, err := os.ReadDir(worktreeDir(cfg))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []Worktree
	for _, e := range ents {
		if filepath.Ext(e.Name()) != ".json" {
			continue
		}
		b, err := os.ReadFile(filepath.Join(worktreeDir(cfg), e.Name()))
		if err != nil {
			continue
		}
		var w Worktree
		if json.Unmarshal(b, &w) != nil || w.ID == "" {
			continue
		}
		if _, err := os.Stat(w.Root); errors.Is(err, os.ErrNotExist) {
			w.Gone = true
		}
		out = append(out, w)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Root < out[j].Root })
	return out, nil
}
