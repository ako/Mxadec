package adc

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"sort"
	"strings"

	"github.com/ako/mxadec/event"
	"github.com/ako/mxadec/facts"
	"github.com/ako/mxadec/internal/lock"
)

// FactSpec describes a fact to add. Links may point at facts in the same
// batch by "@alias", at existing facts by id, or at another project's
// fact by global id (adc://host/owner/repo#REQ-004).
type FactSpec struct {
	Alias   string     `json:"alias,omitempty"`
	ID      string     `json:"id,omitempty"` // normally allocated
	Type    string     `json:"type"`
	Title   string     `json:"title"`
	Body    string     `json:"body,omitempty"`
	Status  string     `json:"status,omitempty"`
	Tags    []string   `json:"tags,omitempty"`
	Source  string     `json:"source,omitempty"`
	Anchors []string   `json:"anchors,omitempty"`
	Links   []LinkSpec `json:"links,omitempty"`
}

// LinkSpec is a link from the fact being added. In JSON it may also be
// written "rel:TO".
type LinkSpec struct {
	Rel  string `json:"rel"`
	To   string `json:"to"`
	Note string `json:"note,omitempty"`
}

// UnmarshalJSON accepts {"rel","to","note"} or "rel:TO".
func (l *LinkSpec) UnmarshalJSON(b []byte) error {
	var s string
	if json.Unmarshal(b, &s) == nil {
		ls, err := ParseLink(s)
		*l = ls
		return err
	}
	type plain LinkSpec
	return json.Unmarshal(b, (*plain)(l))
}

// ParseLink reads "rel:TO".
func ParseLink(s string) (LinkSpec, error) {
	rel, to, ok := strings.Cut(s, ":")
	if !ok || strings.TrimSpace(rel) == "" || strings.TrimSpace(to) == "" {
		return LinkSpec{}, fmt.Errorf("link %q must be REL:ID", s)
	}
	return LinkSpec{Rel: strings.TrimSpace(rel), To: strings.TrimSpace(to)}, nil
}

// SetSpec changes a fact. Tags and anchors are added to what it has.
type SetSpec struct {
	Title   *string
	Body    *string
	Status  string
	Tags    []string
	Anchors []string
	Source  *string
}

func (c *Client) bookPath() string {
	return filepath.Join(filepath.Dir(c.Cfg.OutboxDir()), "facts.json")
}

// Book returns the facts recorded in this clone.
func (c *Client) Book() (*facts.Book, error) {
	if c.disabled {
		return nil, errDisabled
	}
	return facts.LoadBook(c.bookPath())
}

// withBook runs fn with the fact book locked. The events fn returns are
// appended to the outbox before the book is saved, so the book never
// claims a fact the outbox lacks.
func (c *Client) withBook(fn func(b *facts.Book) ([]*event.Event, error)) error {
	if c.disabled {
		return errDisabled
	}
	l, err := lock.Acquire(filepath.Join(filepath.Dir(c.Cfg.OutboxDir()), "facts.lock"))
	if err != nil {
		return err
	}
	defer l.Release()
	b, err := facts.LoadBook(c.bookPath())
	if err != nil {
		return err
	}
	evs, err := fn(b)
	if err != nil {
		return err
	}
	if err := c.Outbox.Append(evs...); err != nil {
		return err
	}
	return b.Save()
}

func (c *Client) factEvent(typ, subject string, data any, o Options) (*event.Event, error) {
	o.Subject = subject
	if o.DataSchema == "" {
		o.DataSchema = facts.SchemaFact
	}
	return c.Build(typ, data, o)
}

// AddFacts adds facts in one batch: ids are allocated first, so links may
// point forward to "@alias"es in the same batch. Every link must name a
// known fact, a fact in the batch, or another project's fact by global id.
func (c *Client) AddFacts(specs []FactSpec, o Options) ([]*facts.Fact, error) {
	var added []*facts.Fact
	err := c.withBook(func(b *facts.Book) ([]*event.Event, error) {
		alias := map[string]string{}
		now := facts.Now()
		for i := range specs {
			s := &specs[i]
			if err := facts.CheckType(s.Type); err != nil {
				return nil, err
			}
			if strings.TrimSpace(s.Title) == "" {
				return nil, fmt.Errorf("a %s needs a title", s.Type)
			}
			if s.Status == "" {
				s.Status = facts.Types[s.Type].Default
			}
			if err := facts.CheckStatus(s.Type, s.Status); err != nil {
				return nil, err
			}
			id := s.ID
			if id == "" {
				id = b.NextID(s.Type)
			} else if _, ok := b.Facts[id]; ok {
				return nil, fmt.Errorf("%s already exists", id)
			}
			f := &facts.Fact{ID: id, Type: s.Type, Title: s.Title, Status: s.Status, Created: now, Updated: now,
				Links: []facts.Link{}, Body: s.Body, Source: s.Source, Tags: uniqSorted(s.Tags), Anchors: uniq(s.Anchors)}
			b.Facts[id] = f // reserve, so the next allocation moves on
			b.Origin[id] = c.Outbox.Stream
			if s.Alias != "" {
				alias["@"+strings.TrimPrefix(s.Alias, "@")] = id
			}
			added = append(added, f)
		}
		for i, s := range specs {
			for _, l := range s.Links {
				to := l.To
				if id, ok := alias[to]; ok {
					to = id
				}
				if err := c.checkLink(b, l.Rel, to); err != nil {
					return nil, fmt.Errorf("%s: %w", added[i].ID, err)
				}
				if !added[i].HasLink(l.Rel, to) {
					added[i].Links = append(added[i].Links, facts.Link{Rel: l.Rel, To: to, Note: l.Note})
				}
			}
		}
		var evs []*event.Event
		for _, f := range added {
			e, err := c.factEvent(facts.TypeAdded, f.ID, f, o)
			if err != nil {
				return nil, err
			}
			evs = append(evs, e)
		}
		return evs, nil
	})
	if err != nil {
		return nil, err
	}
	return added, nil
}

func (c *Client) checkLink(b *facts.Book, rel, to string) error {
	if err := facts.CheckRel(rel); err != nil {
		return err
	}
	if facts.IsExternal(to) {
		return nil
	}
	if _, ok := b.Facts[to]; !ok {
		return fmt.Errorf("link target %s does not exist (another project's fact is named by its global id, adc://host/owner/repo#ID)", to)
	}
	return nil
}

// Link adds FROM <rel> TO.
func (c *Client) Link(from, rel, to, note string, o Options) (bool, error) {
	changed := false
	err := c.withBook(func(b *facts.Book) ([]*event.Event, error) {
		f := b.Facts[from]
		if f == nil {
			return nil, fmt.Errorf("%s does not exist", from)
		}
		if err := c.checkLink(b, rel, to); err != nil {
			return nil, err
		}
		if f.HasLink(rel, to) {
			return nil, nil
		}
		f.Links = append(f.Links, facts.Link{Rel: rel, To: to, Note: note})
		f.Updated = facts.Now()
		changed = true
		e, err := c.factEvent(facts.TypeLinked, from, facts.Link{Rel: rel, To: to, Note: note}, o)
		if err != nil {
			return nil, err
		}
		return []*event.Event{e}, nil
	})
	return changed, err
}

// Unlink removes FROM <rel> TO.
func (c *Client) Unlink(from, rel, to string, o Options) (bool, error) {
	changed := false
	err := c.withBook(func(b *facts.Book) ([]*event.Event, error) {
		f := b.Facts[from]
		if f == nil {
			return nil, fmt.Errorf("%s does not exist", from)
		}
		if !f.HasLink(rel, to) {
			return nil, nil
		}
		if err := b.Apply(facts.TypeUnlinked, from, mustJSON(facts.Link{Rel: rel, To: to})); err != nil {
			return nil, err
		}
		f.Updated = facts.Now()
		changed = true
		e, err := c.factEvent(facts.TypeUnlinked, from, facts.Link{Rel: rel, To: to}, o)
		if err != nil {
			return nil, err
		}
		return []*event.Event{e}, nil
	})
	return changed, err
}

// Set changes a fact's fields and returns what changed.
func (c *Client) Set(id string, s SetSpec, o Options) (facts.Change, error) {
	var ch facts.Change
	err := c.withBook(func(b *facts.Book) ([]*event.Event, error) {
		f := b.Facts[id]
		if f == nil {
			return nil, fmt.Errorf("%s does not exist", id)
		}
		if s.Title != nil && *s.Title != f.Title {
			ch.Title, f.Title = s.Title, *s.Title
		}
		if s.Body != nil && *s.Body != f.Body {
			ch.Body, f.Body = s.Body, *s.Body
		}
		if s.Status != "" && s.Status != f.Status {
			if err := facts.CheckStatus(f.Type, s.Status); err != nil {
				return nil, err
			}
			ch.Status = &facts.StatusChange{From: f.Status, To: s.Status}
			f.Status = s.Status
		}
		if len(s.Tags) > 0 {
			if t := uniqSorted(append(append([]string{}, f.Tags...), s.Tags...)); !equal(t, f.Tags) {
				ch.Tags, f.Tags = t, t
			}
		}
		if len(s.Anchors) > 0 {
			if a := uniq(append(append([]string{}, f.Anchors...), s.Anchors...)); !equal(a, f.Anchors) {
				ch.Anchors, f.Anchors = a, a
			}
		}
		if s.Source != nil && *s.Source != f.Source {
			ch.Source, f.Source = s.Source, *s.Source
		}
		if ch.Empty() {
			return nil, nil
		}
		f.Updated = facts.Now()
		e, err := c.factEvent(facts.TypeChanged, id, ch, o)
		if err != nil {
			return nil, err
		}
		return []*event.Event{e}, nil
	})
	return ch, err
}

// foldIntoBook applies imported fact events to the book, so ids
// allocated later continue after the imported ones.
func (c *Client) foldIntoBook(evs []*event.Event) error {
	return c.withBook(func(b *facts.Book) ([]*event.Event, error) {
		for _, e := range evs {
			kind := event.ShortType(e.Type)
			data := e.Data
			if e.DataSchema == facts.SchemaFactsPy {
				var legacy struct {
					Data json.RawMessage `json:"data"`
				}
				if json.Unmarshal(e.Data, &legacy) != nil {
					continue
				}
				data = legacy.Data
			}
			if err := b.Apply(kind, e.Subject, data); err != nil {
				return nil, fmt.Errorf("%s %s: %w", kind, e.Subject, err)
			}
			if kind == facts.TypeAdded && e.Subject != "" {
				b.Origin[e.Subject] = c.Outbox.Stream
			}
		}
		return nil, nil
	})
}

func mustJSON(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}

func uniq(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if s = strings.TrimSpace(s); s != "" && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

func uniqSorted(in []string) []string {
	out := uniq(in)
	sort.Strings(out)
	return out
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
