package adc

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/ako/mxadec/event"
	"github.com/ako/mxadec/facts"
	"github.com/ako/mxadec/ship"
)

// legacyTypes maps the event kinds facts.py writes to adc types.
var legacyTypes = map[string]string{
	"add":       "fact.added",
	"set":       "fact.changed",
	"change":    "fact.changed",
	"link":      "fact.linked",
	"unlink":    "fact.unlinked",
	"supersede": "fact.superseded",
	"reject":    "assumption.rejected",
	"confirm":   "assumption.confirmed",
}

// LegacyType maps a facts.py event kind to an adc type.
func LegacyType(kind string) string {
	if t, ok := legacyTypes[kind]; ok {
		return event.QualifyType(t)
	}
	if strings.Contains(kind, ".") {
		return event.QualifyType(kind)
	}
	return event.QualifyType("fact." + kind)
}

// ImportResult reports what Import did.
type ImportResult struct {
	Read     int
	Added    int
	Existing int
	// Aligned lists file sinks writing to the imported file whose offsets
	// were moved past the imported events, so the file is not doubled.
	Aligned  []string
	Warnings []string
}

// Import wraps an existing event log into envelopes and appends the events
// not imported before. Lines that are already CloudEvents keep their id;
// facts.py lines ({"at", "event", "id", "data"}) get an id derived from
// their content, so running the import again adds nothing.
func (c *Client) Import(path string) (*ImportResult, error) {
	if c.disabled {
		return nil, errDisabled
	}
	// The worktree lock guards this worktree's file-sink offsets, which
	// the import may move. Clone-wide sinks are aligned only if their lock
	// is free too.
	l, err := ship.TakeLock(c.Cfg, true)
	if err != nil {
		return nil, err
	}
	defer l.Release()
	wt, err := c.Cfg.WorktreeID()
	if err != nil {
		return nil, err
	}

	var r io.Reader
	abs := ""
	if path == "-" {
		r = os.Stdin
	} else {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		r = f
		abs, _ = filepath.Abs(path)
	}

	seen, err := c.importedIDs()
	if err != nil {
		return nil, err
	}
	res := &ImportResult{}
	occurrences := map[string]int{}
	var batch []*event.Event
	br := bufio.NewReaderSize(r, 1<<20)
	for lineNo := 1; ; lineNo++ {
		line, rerr := br.ReadBytes('\n')
		line = bytes.TrimRight(line, "\r\n")
		if len(bytes.TrimSpace(line)) > 0 {
			res.Read++
			e, err := c.wrapLine(line, occurrences, wt)
			if err != nil {
				return nil, fmt.Errorf("%s:%d: %w", path, lineNo, err)
			}
			if seen[e.ID] {
				res.Existing++
			} else {
				seen[e.ID] = true
				batch = append(batch, e)
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return nil, rerr
		}
	}

	before, err := c.Outbox.LastSeq()
	if err != nil {
		return nil, err
	}
	for i := 0; i < len(batch); i += 1000 {
		chunk := batch[i:min(i+1000, len(batch))]
		if err := c.Outbox.Append(chunk...); err != nil {
			return nil, err
		}
		if err := c.recordImported(chunk); err != nil {
			return nil, err
		}
		res.Added += len(chunk)
	}
	// Imported fact history seeds the fact book, so new ids continue after it.
	var factEvents []*event.Event
	for _, e := range batch {
		if k := event.ShortType(e.Type); strings.HasPrefix(k, "fact.") || strings.HasPrefix(k, "assumption.") {
			factEvents = append(factEvents, e)
		}
	}
	if len(factEvents) > 0 {
		if err := c.foldIntoBook(factEvents); err != nil {
			return nil, err
		}
	}
	if res.Added == 0 || abs == "" {
		return res, nil
	}
	after, err := c.Outbox.LastSeq()
	if err != nil {
		return nil, err
	}

	// A data-only file sink that writes to the file just imported already
	// holds these lines; move it past them instead of writing them again.
	for i := range c.Cfg.Sinks {
		sc := &c.Cfg.Sinks[i]
		if sc.Kind != "file" || !samePath(c.Cfg.Abs(sc.Path), abs) {
			continue
		}
		if !sc.WorktreeScoped() {
			cl, err := ship.TakeLock(c.Cfg, false)
			if err != nil {
				res.Warnings = append(res.Warnings, fmt.Sprintf("sink %q: %v; its offset was left alone, so imported lines may be written to %s again", sc.Name, err, sc.Path))
				continue
			}
			defer cl.Release()
		}
		if sc.Format != "data-only" {
			res.Warnings = append(res.Warnings, fmt.Sprintf("sink %q writes envelopes to the imported file; the imported events will be appended to it again", sc.Name))
			continue
		}
		st, err := ship.LoadSinkState(c.Cfg, sc)
		if err != nil {
			return nil, err
		}
		if st.Offset != before {
			res.Warnings = append(res.Warnings, fmt.Sprintf("sink %q had %d unshipped events before the import; its offset was left alone, so imported lines may be written to %s again", sc.Name, before-st.Offset, sc.Path))
			continue
		}
		st.Offset = after
		st.Skipped += after - before
		if err := ship.SaveSinkState(c.Cfg, sc, st); err != nil {
			return nil, err
		}
		res.Aligned = append(res.Aligned, sc.Name)
	}
	return res, nil
}

func (c *Client) wrapLine(line []byte, occ map[string]int, worktree string) (*event.Event, error) {
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(line, &probe); err != nil {
		return nil, err
	}
	if _, ok := probe["specversion"]; ok {
		var e event.Event
		if err := json.Unmarshal(line, &e); err != nil {
			return nil, err
		}
		if e.Source == "" {
			e.Source = c.Cfg.Project.Source
		}
		e.Seq, e.Stream = 0, "" // the outbox assigns a fresh sequence
		if e.Worktree == "" {
			e.Worktree = worktree
		}
		if ps := event.Validate(&e); event.HasErrors(ps) {
			return nil, fmt.Errorf("invalid event: %v", ps)
		}
		return &e, nil
	}

	var legacy struct {
		At    string `json:"at"`
		Event string `json:"event"`
		ID    string `json:"id"`
	}
	if err := json.Unmarshal(line, &legacy); err != nil {
		return nil, err
	}
	if legacy.Event == "" || legacy.At == "" {
		return nil, fmt.Errorf("neither a CloudEvent nor a facts.py event (needs \"at\" and \"event\")")
	}
	t, err := time.Parse(time.RFC3339Nano, legacy.At)
	if err != nil {
		return nil, fmt.Errorf("\"at\": %w", err)
	}
	// Identical lines are told apart by how often they occurred before.
	key := string(line)
	occ[key]++
	idKey := fmt.Sprintf("%s\n%s\n%d", c.Cfg.Project.Source, line, occ[key])
	raw := make([]byte, len(line))
	copy(raw, line)
	typ := LegacyType(legacy.Event)
	e := &event.Event{
		SpecVersion:     event.SpecVersion,
		ID:              event.DeterministicULID(t, []byte(idKey)).String(),
		Source:          c.Cfg.Project.Source,
		Type:            typ,
		Subject:         legacy.ID,
		Time:            t.UTC(),
		DataSchema:      facts.SchemaFactsPy,
		DataContentType: "application/json",
		Tool:            "adc-import " + UserAgent(),
		Worktree:        worktree,
		Classification:  c.Cfg.Project.Classification,
		Data:            raw,
	}
	if err := c.Redact(e); err != nil {
		return nil, err
	}
	return e, nil
}

func (c *Client) importIndex() string { return filepath.Join(c.Cfg.StateDir(), "imported.ids") }

func (c *Client) importedIDs() (map[string]bool, error) {
	seen := map[string]bool{}
	b, err := os.ReadFile(c.importIndex())
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	for _, id := range strings.Fields(string(b)) {
		seen[id] = true
	}
	// Events still in the outbox count too, e.g. re-imported envelopes.
	err = c.Outbox.Scan(1, func(e *event.Event) bool {
		seen[e.ID] = true
		return true
	})
	return seen, err
}

func (c *Client) recordImported(evs []*event.Event) error {
	if err := os.MkdirAll(c.Cfg.StateDir(), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(c.importIndex(), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	var b strings.Builder
	for _, e := range evs {
		b.WriteString(e.ID)
		b.WriteByte('\n')
	}
	if _, err := f.WriteString(b.String()); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func samePath(a, b string) bool {
	if a == b {
		return true
	}
	ai, err1 := os.Stat(a)
	bi, err2 := os.Stat(b)
	return err1 == nil && err2 == nil && os.SameFile(ai, bi)
}
