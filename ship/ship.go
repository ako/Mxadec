package ship

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/ako/mxadec/config"
	"github.com/ako/mxadec/event"
	"github.com/ako/mxadec/internal/lock"
	"github.com/ako/mxadec/outbox"
	"github.com/ako/mxadec/sink"
)

// MaxRejects is how many times a sink may reject an event before it is
// moved to the dead-letter file.
const MaxRejects = 3

// MaxBackoff caps the delay between retries.
const MaxBackoff = time.Hour

// ErrBusy means another shipper holds the ship lock.
var ErrBusy = errors.New("another adc ship or adc daemon is running")

// Shipper delivers outbox events to sinks.
type Shipper struct {
	Cfg       *config.Config
	Outbox    *outbox.Outbox
	UserAgent string
	// Log receives progress lines; nil discards them.
	Log func(format string, args ...any)
	// Poll is the daemon's outbox polling interval.
	Poll time.Duration
	// NewSink builds sinks; tests replace it. Defaults to sink.New.
	NewSink func(*config.Config, *config.Sink, string) (sink.Sink, error)

	now func() time.Time
}

// Result summarises one sink's run.
type Result struct {
	Sink    string
	Shipped int64
	Skipped int64
	Dead    int64
	Err     error
	// Fatal means the sink could not be built (bad config, unsupported
	// kind); retrying will not help.
	Fatal bool
	// Busy means another shipper holds this sink's lock and was left to it.
	Busy bool
}

func (s *Shipper) logf(f string, a ...any) {
	if s.Log != nil {
		s.Log(f, a...)
	}
}

func (s *Shipper) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

// LockPath is the file a ship lock is taken on. Sinks shared by the
// clone use one lock; worktree-scoped sinks use one lock per worktree, so
// agents in parallel worktrees can each ship their own file sinks while a
// single shipper serves the remote ones.
func LockPath(cfg *config.Config, worktree bool) (string, error) {
	dir := filepath.Dir(cfg.OutboxDir())
	if !worktree {
		return filepath.Join(dir, "ship.lock"), nil
	}
	id, err := cfg.WorktreeID()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "ship-"+id+".lock"), nil
}

// TakeLock takes a ship lock without waiting; ErrBusy if it is held.
func TakeLock(cfg *config.Config, worktree bool) (*lock.Lock, error) {
	p, err := LockPath(cfg, worktree)
	if err != nil {
		return nil, err
	}
	l, err := lock.TryLock(p)
	if errors.Is(err, lock.ErrHeld) {
		return nil, ErrBusy
	}
	return l, err
}

// lockGroups takes the locks the given sinks need. It returns the sinks
// it can ship, the sinks left to another shipper, and a release func.
// ErrBusy means every lock was held.
func (s *Shipper) lockGroups(sinks []*config.Sink) (mine, busy []*config.Sink, release func(), err error) {
	var held []*lock.Lock
	release = func() {
		for _, l := range held {
			l.Release()
		}
	}
	for _, worktree := range []bool{false, true} {
		var group []*config.Sink
		for _, sc := range sinks {
			if sc.WorktreeScoped() == worktree {
				group = append(group, sc)
			}
		}
		if len(group) == 0 {
			continue
		}
		l, lerr := TakeLock(s.Cfg, worktree)
		switch {
		case errors.Is(lerr, ErrBusy):
			busy = append(busy, group...)
		case lerr != nil:
			release()
			return nil, nil, func() {}, lerr
		default:
			held = append(held, l)
			mine = append(mine, group...)
		}
	}
	if len(mine) == 0 && len(busy) > 0 {
		release()
		return nil, nil, func() {}, ErrBusy
	}
	return mine, busy, release, nil
}

// Once drains every selected sink once and returns. Sinks run in
// parallel; a failing sink does not stop the others. only, if set, limits
// the run to that sink.
func (s *Shipper) Once(ctx context.Context, only string) ([]Result, error) {
	all, err := s.selected(only)
	if err != nil {
		return nil, err
	}
	sinks, busy, release, err := s.lockGroups(all)
	if err != nil {
		return nil, err
	}
	defer release()
	RegisterWorktree(s.Cfg)
	results := make([]Result, len(sinks), len(sinks)+len(busy))
	var wg sync.WaitGroup
	for i, sc := range sinks {
		wg.Add(1)
		go func(i int, sc *config.Sink) {
			defer wg.Done()
			results[i] = s.runOnce(ctx, sc)
		}(i, sc)
	}
	wg.Wait()
	for _, sc := range busy {
		results = append(results, Result{Sink: sc.Name, Busy: true})
	}
	s.gc()
	return results, nil
}

// Daemon ships continuously until ctx is cancelled, retrying each sink
// with exponential backoff up to MaxBackoff.
func (s *Shipper) Daemon(ctx context.Context, only string) error {
	all, err := s.selected(only)
	if err != nil {
		return err
	}
	sinks, busy, release, err := s.lockGroups(all)
	if err != nil {
		return err
	}
	defer release()
	RegisterWorktree(s.Cfg)
	for _, sc := range busy {
		s.logf("%s: another shipper serves this sink", sc.Name)
	}
	poll := s.Poll
	if poll <= 0 {
		poll = time.Second
	}
	var wg sync.WaitGroup
	for _, sc := range sinks {
		wg.Add(1)
		go func(sc *config.Sink) {
			defer wg.Done()
			s.loop(ctx, sc, poll)
		}(sc)
	}
	gcTick := time.NewTicker(time.Minute)
	defer gcTick.Stop()
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return nil
		case <-gcTick.C:
			s.gc()
		}
	}
}

func (s *Shipper) selected(only string) ([]*config.Sink, error) {
	if only != "" {
		sc, ok := s.Cfg.Sink(only)
		if !ok {
			return nil, fmt.Errorf("no sink named %q", only)
		}
		return []*config.Sink{sc}, nil
	}
	return s.Cfg.ActiveSinks()
}

func (s *Shipper) build(sc *config.Sink) (sink.Sink, error) {
	nf := s.NewSink
	if nf == nil {
		nf = sink.New
	}
	return nf(s.Cfg, sc, s.UserAgent)
}

func (s *Shipper) runOnce(ctx context.Context, sc *config.Sink) Result {
	res := Result{Sink: sc.Name}
	st, err := LoadSinkState(s.Cfg, sc)
	if err != nil {
		res.Err = err
		return res
	}
	before := *st
	sk, err := s.build(sc)
	if err != nil {
		s.fail(sc, st, err)
		res.Err = err
		res.Fatal = true
		return res
	}
	defer sk.Close()
	err = s.drain(ctx, sc, sk, st)
	if err != nil {
		s.fail(sc, st, err)
	} else {
		s.ok(sc, st)
	}
	res.Shipped = st.Shipped - before.Shipped
	res.Skipped = st.Skipped - before.Skipped
	res.Dead = st.Dead - before.Dead
	res.Err = err
	return res
}

func (s *Shipper) loop(ctx context.Context, sc *config.Sink, poll time.Duration) {
	var sk sink.Sink
	defer func() {
		if sk != nil {
			sk.Close()
		}
	}()
	for {
		st, err := LoadSinkState(s.Cfg, sc)
		if err == nil {
			if wait := st.NextAttempt.Sub(s.clock()); wait > 0 {
				if !sleep(ctx, min(wait, poll*30)) {
					return
				}
				continue
			}
			if sk == nil {
				sk, err = s.build(sc)
			}
			if err == nil {
				before := st.Shipped
				err = s.drain(ctx, sc, sk, st)
				if n := st.Shipped - before; n > 0 {
					s.logf("%s: shipped %d", sc.Name, n)
				}
			}
			if err != nil && ctx.Err() == nil {
				s.fail(sc, st, err)
				s.logf("%s: %v (retry at %s)", sc.Name, err, st.NextAttempt.Format(time.TimeOnly))
			} else if err == nil {
				s.ok(sc, st)
			}
		} else {
			s.logf("%s: %v", sc.Name, err)
		}
		if !sleep(ctx, poll) {
			return
		}
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (s *Shipper) ok(sc *config.Sink, st *State) {
	if st.Failures != 0 || !st.NextAttempt.IsZero() {
		st.Failures = 0
		st.NextAttempt = time.Time{}
	}
	SaveSinkState(s.Cfg, sc, st)
}

func (s *Shipper) fail(sc *config.Sink, st *State, err error) {
	st.Failures++
	st.LastError = err.Error()
	st.LastErrorAt = s.clock().UTC()
	d := Backoff(st.Failures)
	if ra := sink.RetryAfter(err); ra > d {
		d = min(ra, MaxBackoff)
	}
	st.NextAttempt = s.clock().Add(d).UTC()
	SaveSinkState(s.Cfg, sc, st)
}

// Backoff is the delay after n consecutive failures: 1s, 2s, 4s … capped
// at MaxBackoff, with ±20% jitter.
func Backoff(n int) time.Duration {
	if n < 1 {
		return 0
	}
	d := time.Second << min(n-1, 12)
	if d > MaxBackoff {
		d = MaxBackoff
	}
	j := 0.8 + 0.4*rand.Float64()
	return time.Duration(float64(d) * j)
}

func batchSize(sc *config.Sink) int {
	if sc.Kind == "http" && sc.Batch > 0 {
		return sc.Batch
	}
	return 1000
}

// wants reports whether the sink takes the event, by worktree,
// classification and type filter. A worktree-scoped sink takes events
// emitted in its own worktree (worktree is this worktree's id), and
// events that name no worktree.
func wants(sc *config.Sink, projectClass, worktree string, e *event.Event) bool {
	if sc.WorktreeScoped() && e.Worktree != "" && e.Worktree != worktree {
		return false
	}
	cls := e.Classification
	if cls == "" {
		cls = projectClass
	}
	if !config.Allows(sc.MaxClassification, cls) {
		return false
	}
	if len(sc.Types) == 0 {
		return true
	}
	for _, pat := range sc.Types {
		if ok, _ := path.Match(pat, e.Type); ok {
			return true
		}
		if ok, _ := path.Match(pat, event.ShortType(e.Type)); ok {
			return true
		}
	}
	return false
}

// withContent leaves out data.content, the prompt and tool text of
// session events, for a sink with content = "metadata". Facts are always
// sent whole. The event keeps its id, so offsets and dedupe are unchanged.
func withContent(sc *config.Sink, e *event.Event) *event.Event {
	if sc.Content != "metadata" || !strings.HasPrefix(event.ShortType(e.Type), "session.") {
		return e
	}
	var m map[string]json.RawMessage
	if json.Unmarshal(e.Data, &m) != nil {
		return e
	}
	if _, ok := m["content"]; !ok {
		return e
	}
	delete(m, "content")
	m["content_omitted"] = json.RawMessage("true")
	b, err := json.Marshal(m)
	if err != nil {
		return e
	}
	c := *e
	c.Data = b
	return &c
}

// drain ships until the sink is caught up or an error stops it. State is
// saved after every batch.
func (s *Shipper) drain(ctx context.Context, sc *config.Sink, sk sink.Sink, st *State) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		evs, err := s.Outbox.Read(st.Offset+1, batchSize(sc))
		if err != nil {
			return err
		}
		if len(evs) == 0 {
			return nil
		}
		if first := evs[0].Seq; first > st.Offset+1 {
			s.logf("%s: events %d-%d were removed from the outbox before shipping", sc.Name, st.Offset+1, first-1)
		}
		wt := ""
		if sc.WorktreeScoped() {
			if wt, err = s.Cfg.WorktreeID(); err != nil {
				return err
			}
		}
		var send []*event.Event
		for _, e := range evs {
			if wants(sc, s.Cfg.Project.Classification, wt, e) {
				send = append(send, withContent(sc, e))
			}
		}
		rejected := map[string]string{}
		var sendErr error
		if len(send) > 0 {
			rejected, sendErr = s.send(ctx, sk, send)
		}
		blocked := s.advance(sc, st, evs, send, rejected, sendErr)
		if err := SaveSinkState(s.Cfg, sc, st); err != nil {
			return err
		}
		if blocked != nil {
			return blocked
		}
	}
}

// send delivers a batch. When the whole batch is refused as permanent, it
// retries event by event to find which events are at fault.
func (s *Shipper) send(ctx context.Context, sk sink.Sink, evs []*event.Event) (map[string]string, error) {
	rej, err := sk.Send(ctx, evs)
	if err == nil {
		if rej == nil {
			rej = map[string]string{}
		}
		return rej, nil
	}
	if !sink.IsPermanent(err) {
		return nil, err
	}
	if len(evs) == 1 {
		return map[string]string{evs[0].ID: err.Error()}, nil
	}
	out := map[string]string{}
	for i, e := range evs {
		r, err := sk.Send(ctx, []*event.Event{e})
		switch {
		case err == nil:
			for k, v := range r {
				out[k] = v
			}
		case sink.IsPermanent(err):
			out[e.ID] = err.Error()
		default:
			// Report what is known so far; the rest waits for a retry.
			return out, &partial{n: i, err: err}
		}
	}
	return out, nil
}

// partial means the first n events of a batch were handled before a
// retryable error.
type partial struct {
	n   int
	err error
}

func (p *partial) Error() string { return p.err.Error() }
func (p *partial) Unwrap() error { return p.err }

// advance moves the offset over handled events. It returns an error when
// an event still blocks the sink.
func (s *Shipper) advance(sc *config.Sink, st *State, evs, send []*event.Event, rejected map[string]string, sendErr error) error {
	// Which sent events count as delivered.
	delivered := map[string]bool{}
	var stopErr error
	if sendErr != nil {
		var p *partial
		if errors.As(sendErr, &p) {
			for _, e := range send[:p.n] {
				delivered[e.ID] = true
			}
			stopErr = p.err
		} else {
			stopErr = sendErr
		}
	} else {
		for _, e := range send {
			delivered[e.ID] = true
		}
	}
	sent := map[string]bool{}
	for _, e := range send {
		sent[e.ID] = true
	}
	now := s.clock().UTC()
	for _, e := range evs {
		switch {
		case !sent[e.ID]:
			st.Skipped++
		case !delivered[e.ID]:
			return stopErr
		case rejected[e.ID] != "":
			if st.Rejects == nil {
				st.Rejects = map[string]int{}
			}
			st.Rejects[e.ID]++
			if st.Rejects[e.ID] < MaxRejects {
				return fmt.Errorf("event %s (seq %d) rejected (%d of %d): %s", e.ID, e.Seq, st.Rejects[e.ID], MaxRejects, rejected[e.ID])
			}
			if err := s.deadLetter(sc.Name, e, rejected[e.ID]); err != nil {
				return err
			}
			delete(st.Rejects, e.ID)
			st.Dead++
			s.logf("%s: event %s (seq %d) moved to dead letters: %s", sc.Name, e.ID, e.Seq, rejected[e.ID])
		default:
			st.Shipped++
			st.LastShippedAt = now
			delete(st.Rejects, e.ID)
		}
		st.Offset = e.Seq
	}
	if len(st.Rejects) == 0 {
		st.Rejects = nil
	}
	return stopErr
}

// DeadLetter is one line of .adc/dead/<sink>.jsonl.
type DeadLetter struct {
	Sink   string          `json:"sink"`
	At     time.Time       `json:"at"`
	Reason string          `json:"reason"`
	Event  json.RawMessage `json:"event"`
}

func (s *Shipper) deadLetter(name string, e *event.Event, reason string) error {
	dir := s.Cfg.DeadDir()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	raw, err := e.MarshalJSON()
	if err != nil {
		return err
	}
	b, err := json.Marshal(DeadLetter{Sink: name, At: s.clock().UTC(), Reason: reason, Event: raw})
	if err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, name+".jsonl"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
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
	return f.Close()
}

// gc drops outbox segments that every enabled sink has shipped and that
// are older than retain_days. A worktree-scoped sink counts once per
// registered worktree that still exists and has shipped to it.
func (s *Shipper) gc() {
	minOff := int64(-1)
	note := func(off int64) {
		if minOff < 0 || off < minOff {
			minOff = off
		}
	}
	wts, err := Worktrees(s.Cfg)
	if err != nil {
		return
	}
	for i := range s.Cfg.Sinks {
		sc := &s.Cfg.Sinks[i]
		if !sc.IsEnabled() {
			continue
		}
		if !sc.WorktreeScoped() {
			st, err := LoadState(s.Cfg.StateDir(), sc.Name)
			if err != nil {
				return
			}
			note(st.Offset)
			continue
		}
		for _, w := range wts {
			if w.Gone {
				continue
			}
			name := sc.Name + "@" + w.ID
			if _, err := os.Stat(statePath(s.Cfg.StateDir(), name)); err != nil {
				continue
			}
			st, err := LoadState(s.Cfg.StateDir(), name)
			if err != nil {
				return
			}
			note(st.Offset)
		}
	}
	if minOff <= 0 {
		return
	}
	retain := time.Duration(s.Cfg.Outbox.RetainDays) * 24 * time.Hour
	if n, err := s.Outbox.GC(minOff, retain); err != nil {
		s.logf("gc: %v", err)
	} else if n > 0 {
		s.logf("gc: removed %d shipped segment(s)", n)
	}
}
