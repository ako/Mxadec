package adc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/ako/mxadec/config"
	"github.com/ako/mxadec/event"
	"github.com/ako/mxadec/facts"
)

// SyncResult reports what "adc fact sync" read from a lake.
type SyncResult struct {
	Sink         string
	Read         int              // fact events the lake holds for this project
	Applied      int              // events from other clones applied to the book
	NewFacts     []string         // facts other clones added, now known here
	Clones       int              // other clones heard from
	NewConflicts []facts.Conflict // ids another clone used for a different fact, found now
	Conflicts    []facts.Conflict // every known conflict
}

// SyncSink returns the sink fact history is read back from: the named
// one, or the first enabled sink with sync set. It returns nil when none has.
func (c *Client) SyncSink(name string) (*config.Sink, error) {
	if c.disabled {
		return nil, errDisabled
	}
	for i := range c.Cfg.Sinks {
		s := &c.Cfg.Sinks[i]
		if name != "" && s.Name != name {
			continue
		}
		if s.Sync != "" && (name != "" || s.IsEnabled()) {
			return s, nil
		}
		if name != "" {
			return nil, fmt.Errorf("sink %q has no sync setting", name)
		}
	}
	if name != "" {
		return nil, fmt.Errorf("no sink named %q", name)
	}
	return nil, nil
}

// SyncIfStale syncs when a sink has sync set and the last attempt is
// older than maxAge. It returns nil, nil when nothing was due.
func (c *Client) SyncIfStale(ctx context.Context, maxAge time.Duration) (*SyncResult, error) {
	s, err := c.SyncSink("")
	if err != nil || s == nil {
		return nil, err
	}
	b, err := c.Book()
	if err != nil {
		return nil, err
	}
	if t, err := time.Parse(time.RFC3339, b.SyncTried); err == nil && time.Since(t) < maxAge {
		return nil, nil
	}
	return c.Sync(ctx, s.Name)
}

// Sync reads the project's fact events from the lake and applies other
// clones' events to the fact book, so ids allocated here continue after
// theirs. An id another clone used for a different fact is a conflict:
// it is reported and that clone's events about it are left out.
func (c *Client) Sync(ctx context.Context, sinkName string) (*SyncResult, error) {
	s, err := c.SyncSink(sinkName)
	if err != nil {
		return nil, err
	}
	if s == nil {
		return nil, errors.New("no sink has sync set; add sync = \"duckgraphlake\" (or \"adc\") to the lake's sink")
	}
	evs, fetchErr := c.fetchFactLog(ctx, s)
	res := &SyncResult{Sink: s.Name, Read: len(evs)}
	err = c.withBook(func(b *facts.Book) ([]*event.Event, error) {
		b.SyncTried = facts.Now()
		if fetchErr != nil {
			return nil, nil // remember the attempt, so callers back off
		}
		c.applySynced(b, evs, res)
		b.LastSync = b.SyncTried
		for _, k := range sortedKeys(b.Conflicts) {
			res.Conflicts = append(res.Conflicts, b.Conflicts[k])
		}
		return nil, nil
	})
	if fetchErr != nil {
		return nil, fmt.Errorf("sync from %s: %w", s.Name, fetchErr)
	}
	return res, err
}

// applySynced folds other clones' events into the book in time order.
func (c *Client) applySynced(b *facts.Book, evs []*event.Event, res *SyncResult) {
	own := c.Outbox.Stream
	seen := map[string]bool{}
	var todo []*event.Event
	for _, e := range evs {
		if e.Stream == "" || e.Stream == own || e.Seq <= b.Synced[e.Stream] || seen[e.ID] || e.Subject == "" {
			continue
		}
		seen[e.ID] = true
		todo = append(todo, e)
	}
	sort.SliceStable(todo, func(i, j int) bool {
		a, z := todo[i], todo[j]
		if !a.Time.Equal(z.Time) {
			return a.Time.Before(z.Time)
		}
		if a.Stream != z.Stream {
			return a.Stream < z.Stream
		}
		return a.Seq < z.Seq
	})
	clones := map[string]bool{}
	for _, e := range todo {
		clones[e.Stream] = true
		if e.Seq > b.Synced[e.Stream] {
			b.Synced[e.Stream] = e.Seq
		}
		kind, id := event.ShortType(e.Type), e.Subject
		key := e.Stream + "|" + id
		if _, bad := b.Conflicts[key]; bad {
			continue
		}
		data := e.Data
		if kind == facts.TypeAdded {
			var theirs facts.Fact
			if json.Unmarshal(data, &theirs) != nil {
				continue
			}
			ours, have := b.Facts[id]
			origin := b.Origin[id]
			switch {
			case !have:
				res.NewFacts = append(res.NewFacts, id)
			case origin == e.Stream:
				// the same clone added it again: take the newer record
			case ours.Type == theirs.Type && ours.Title == theirs.Title:
				// the same fact recorded in both clones: keep ours
				continue
			default:
				cf := facts.Conflict{ID: id, Stream: e.Stream, Theirs: theirs.Title, Ours: ours.Title, At: event.FormatTime(e.Time)}
				b.Conflicts[key] = cf
				res.NewConflicts = append(res.NewConflicts, cf)
				continue
			}
			if b.Apply(kind, id, data) == nil {
				b.Origin[id] = e.Stream
				res.Applied++
			}
			continue
		}
		f := b.Facts[id]
		if f == nil {
			continue
		}
		// Once two clones used an id for different facts, a third clone's
		// change could mean either: take changes only from the clone that
		// added the fact kept here.
		if origin := b.Origin[id]; origin != "" && origin != e.Stream && conflicted(b, id) {
			continue
		}
		// A change older than what the book already shows does not undo it.
		if kind != facts.TypeLinked && kind != facts.TypeUnlinked {
			if t, err := time.Parse(time.RFC3339, f.Updated); err == nil && e.Time.Before(t) {
				continue
			}
		}
		if b.Apply(kind, id, data) == nil {
			f.Updated = event.FormatTime(e.Time)
			res.Applied++
		}
	}
	res.Clones = len(clones)
}

// fetchFactLog reads every fact event the lake holds for this project.
func (c *Client) fetchFactLog(ctx context.Context, s *config.Sink) ([]*event.Event, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Duration(s.TimeoutS)*time.Second)
	defer cancel()
	ref := s.SyncAuth
	if ref == "" {
		ref = s.Auth
	}
	var token string
	if ref != "" {
		t, err := config.ResolveSecret(ref)
		if err != nil {
			return nil, fmt.Errorf("auth: %w", err)
		}
		token = t
	}
	switch s.Sync {
	case "duckgraphlake":
		return c.fetchDuckgraphlake(ctx, s, token)
	case "adc":
		return c.fetchAdc(ctx, s, token)
	}
	return nil, fmt.Errorf("unknown sync %q", s.Sync)
}

func (c *Client) doRequest(req *http.Request, token string) ([]byte, error) {
	req.Header.Set("User-Agent", UserAgent())
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode/100 != 2 {
		msg := strings.TrimSpace(string(body))
		if len(msg) > 300 {
			msg = msg[:300] + "…"
		}
		return nil, fmt.Errorf("%s answered %s: %s", req.URL.Host, resp.Status, msg)
	}
	return body, nil
}

// syncURL is sync_url, or the default: for duckgraphlake the lake's
// /api/sql, for adc the sink's own url.
func syncURL(s *config.Sink) (string, error) {
	if s.SyncURL != "" {
		return s.SyncURL, nil
	}
	if s.Sync == "adc" {
		return s.URL, nil
	}
	u, err := url.Parse(s.URL)
	if err != nil {
		return "", err
	}
	return u.Scheme + "://" + u.Host + "/api/sql", nil
}

// fetchDuckgraphlake asks the lake's SQL endpoint for the project's rows
// of trace.fact_log (see lake/duckgraphlake/adc_views.sql). A token
// scoped to read only that view is enough.
func (c *Client) fetchDuckgraphlake(ctx context.Context, s *config.Sink, token string) ([]*event.Event, error) {
	u, err := syncURL(s)
	if err != nil {
		return nil, err
	}
	q := fmt.Sprintf("SELECT id, type, subject, time, stream, seq, data FROM %s WHERE source = '%s'",
		s.SyncView, strings.ReplaceAll(c.Cfg.Project.Source, "'", "''"))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, strings.NewReader(q))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "text/plain")
	body, err := c.doRequest(req, token)
	if err != nil {
		if strings.Contains(err.Error(), "does not exist") {
			err = fmt.Errorf("%w (has the lake run lake/duckgraphlake/adc_views.sql, e.g. with --init?)", err)
		}
		return nil, err
	}
	var out struct {
		Columns []struct {
			Name string `json:"name"`
		} `json:"columns"`
		Rows  [][]any `json:"rows"`
		Error string  `json:"error"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("lake answer is not JSON: %w", err)
	}
	if out.Error != "" {
		return nil, errors.New(out.Error)
	}
	col := map[string]int{}
	for i, cl := range out.Columns {
		col[cl.Name] = i
	}
	for _, need := range []string{"id", "type", "subject", "time", "stream", "seq", "data"} {
		if _, ok := col[need]; !ok {
			return nil, fmt.Errorf("lake answer lacks column %q", need)
		}
	}
	str := func(r []any, name string) string {
		v, _ := r[col[name]].(string)
		return v
	}
	evs := make([]*event.Event, 0, len(out.Rows))
	for _, r := range out.Rows {
		if len(r) < len(out.Columns) {
			continue
		}
		t, err := parseLakeTime(str(r, "time"))
		if err != nil {
			return nil, err
		}
		var seq int64
		switch v := r[col["seq"]].(type) {
		case float64:
			seq = int64(v)
		case string:
			fmt.Sscan(v, &seq)
		}
		data := str(r, "data")
		if !json.Valid([]byte(data)) {
			continue
		}
		evs = append(evs, &event.Event{ID: str(r, "id"), Type: event.QualifyType(str(r, "type")), Subject: str(r, "subject"),
			Time: t, Stream: str(r, "stream"), Seq: seq, Source: c.Cfg.Project.Source,
			DataSchema: facts.SchemaFact, Data: json.RawMessage(data)})
	}
	return evs, nil
}

func parseLakeTime(s string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999999-07", "2006-01-02 15:04:05.999999999-07:00", "2006-01-02 15:04:05-07"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("lake time %q not understood", s)
}

// fetchAdc GETs the project's fact events as a CloudEvents batch, as adc
// receive serves them: <url>?source=...&type=fact.*&type=assumption.*.
func (c *Client) fetchAdc(ctx context.Context, s *config.Sink, token string) ([]*event.Event, error) {
	u, err := syncURL(s)
	if err != nil {
		return nil, err
	}
	pu, err := url.Parse(u)
	if err != nil {
		return nil, err
	}
	q := pu.Query()
	q.Set("source", c.Cfg.Project.Source)
	q.Add("type", "fact.*")
	q.Add("type", "assumption.*")
	pu.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, pu.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/cloudevents-batch+json")
	body, err := c.doRequest(req, token)
	if err != nil {
		return nil, err
	}
	var evs []*event.Event
	if err := json.NewDecoder(bytes.NewReader(body)).Decode(&evs); err != nil {
		return nil, fmt.Errorf("lake answer is not a CloudEvents batch: %w", err)
	}
	for _, e := range evs {
		if e.DataSchema == facts.SchemaFactsPy {
			var legacy struct {
				Data json.RawMessage `json:"data"`
			}
			if json.Unmarshal(e.Data, &legacy) == nil && len(legacy.Data) > 0 {
				e.Data = legacy.Data
			}
		}
	}
	return evs, nil
}

func sortedKeys[V any](m map[string]V) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

func conflicted(b *facts.Book, id string) bool {
	for _, cf := range b.Conflicts {
		if cf.ID == id {
			return true
		}
	}
	return false
}
