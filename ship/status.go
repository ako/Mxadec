package ship

import (
	"errors"
	"fmt"
	"time"

	"github.com/ako/mxadec/config"
	"github.com/ako/mxadec/event"
	"github.com/ako/mxadec/internal/gitinfo"
	"github.com/ako/mxadec/outbox"
)

// SinkStatus is one row of adc status.
type SinkStatus struct {
	Name          string    `json:"name"`
	Kind          string    `json:"kind"`
	Scope         string    `json:"scope"` // clone or worktree
	Enabled       bool      `json:"enabled"`
	Offset        int64     `json:"offset"`
	Waiting       int64     `json:"waiting"`
	Shipped       int64     `json:"shipped"`
	Skipped       int64     `json:"skipped"`
	Dead          int64     `json:"dead"`
	LastShippedAt time.Time `json:"last_shipped_at,omitzero"`
	LastError     string    `json:"last_error,omitempty"`
	LastErrorAt   time.Time `json:"last_error_at,omitzero"`
	NextAttempt   time.Time `json:"next_attempt,omitzero"`
}

// Status is the outbox and per-sink delivery state.
type Status struct {
	Source   string `json:"source"`
	Outbox   string `json:"outbox"`
	Shared   bool   `json:"shared"` // outbox shared by the clone's worktrees
	Stream   string `json:"stream"`
	Worktree string `json:"worktree"`
	Branch   string `json:"branch,omitempty"`
	FirstSeq int64  `json:"first_seq"`
	LastSeq  int64  `json:"last_seq"`
	Segments int    `json:"segments"`
	// Worktrees lists the worktrees that have shipped from this outbox.
	Worktrees []Worktree   `json:"worktrees,omitempty"`
	Sinks     []SinkStatus `json:"sinks"`
	// ShipLocked: another shipper serves the clone's shared sinks.
	ShipLocked bool `json:"ship_running"`
}

// GetStatus reads the state of every configured sink.
func GetStatus(cfg *config.Config, ob *outbox.Outbox) (*Status, error) {
	segs, err := ob.Segments()
	if err != nil {
		return nil, err
	}
	wt, err := cfg.WorktreeID()
	if err != nil {
		return nil, err
	}
	st := &Status{Source: cfg.Project.Source, Outbox: cfg.OutboxDir(), Shared: cfg.SharedOutbox(),
		Stream: ob.Stream, Worktree: wt, Branch: gitinfo.Branch(cfg.Root), Segments: len(segs)}
	if st.Worktrees, err = Worktrees(cfg); err != nil {
		return nil, err
	}
	if st.LastSeq, err = ob.LastSeq(); err != nil {
		return nil, err
	}
	if st.FirstSeq, err = ob.FirstSeq(); err != nil {
		return nil, err
	}
	if l, err := TakeLock(cfg, false); errors.Is(err, ErrBusy) {
		st.ShipLocked = true
	} else if err == nil {
		l.Release()
	}
	active, err := cfg.ActiveSinks()
	if err != nil {
		return nil, err
	}
	isActive := map[string]bool{}
	for _, a := range active {
		isActive[a.Name] = true
	}
	for i := range cfg.Sinks {
		sc := &cfg.Sinks[i]
		s, err := LoadSinkState(cfg, sc)
		if err != nil {
			return nil, fmt.Errorf("sink %q: %w", sc.Name, err)
		}
		// Count what the sink would actually take, not just the seq gap:
		// filters and other worktrees' events are skipped.
		wtID := ""
		if sc.WorktreeScoped() {
			wtID = wt
		}
		var w int64
		if err := ob.Scan(s.Offset+1, func(e *event.Event) bool {
			if wants(sc, cfg.Project.Classification, wtID, e) {
				w++
			}
			return true
		}); err != nil {
			return nil, err
		}
		st.Sinks = append(st.Sinks, SinkStatus{
			Name: sc.Name, Kind: sc.Kind, Scope: scope(sc), Enabled: isActive[sc.Name],
			Offset: s.Offset, Waiting: w, Shipped: s.Shipped, Skipped: s.Skipped, Dead: s.Dead,
			LastShippedAt: s.LastShippedAt, LastError: s.LastError, LastErrorAt: s.LastErrorAt, NextAttempt: s.NextAttempt,
		})
	}
	return st, nil
}

// Replay moves a sink's offset back so it resends history from the event
// matching from: an event id, an RFC 3339 time, "start", or "seq:N".
// It returns the first seq that will be resent.
func Replay(cfg *config.Config, ob *outbox.Outbox, sinkName, from string) (int64, error) {
	sc, ok := cfg.Sink(sinkName)
	if !ok {
		return 0, fmt.Errorf("no sink named %q", sinkName)
	}
	l, err := TakeLock(cfg, sc.WorktreeScoped())
	if err != nil {
		return 0, err
	}
	defer l.Release()

	first, err := ob.FirstSeq()
	if err != nil {
		return 0, err
	}
	if first == 0 {
		return 0, errors.New("the outbox is empty")
	}
	target := int64(0)
	var tm time.Time
	var seqN int64
	switch {
	case from == "start" || from == "":
		target = first
	case len(from) > 4 && from[:4] == "seq:":
		if _, err := fmt.Sscan(from[4:], &seqN); err != nil || seqN < 1 {
			return 0, fmt.Errorf("bad sequence %q", from)
		}
		if seqN < first {
			return 0, fmt.Errorf("seq %d is no longer in the outbox (oldest is %d)", seqN, first)
		}
		target = seqN
	default:
		if t, err := time.Parse(time.RFC3339Nano, from); err == nil {
			tm = t
		} else if t, err := time.Parse("2006-01-02", from); err == nil {
			tm = t
		} else if _, err := event.ParseULID(from); err != nil {
			return 0, fmt.Errorf("--from %q is not an event id, a time, \"start\" or seq:N", from)
		}
		err := ob.Scan(first, func(e *event.Event) bool {
			if (!tm.IsZero() && !e.Time.Before(tm)) || e.ID == from {
				target = e.Seq
				return false
			}
			return true
		})
		if err != nil {
			return 0, err
		}
		if target == 0 {
			return 0, fmt.Errorf("no retained event matches %q", from)
		}
	}
	st, err := LoadSinkState(cfg, sc)
	if err != nil {
		return 0, err
	}
	st.Offset = target - 1
	st.Failures = 0
	st.NextAttempt = time.Time{}
	st.Rejects = nil
	if err := SaveSinkState(cfg, sc, st); err != nil {
		return 0, err
	}
	return target, nil
}

func scope(sc *config.Sink) string {
	if sc.WorktreeScoped() {
		return "worktree"
	}
	return "clone"
}
