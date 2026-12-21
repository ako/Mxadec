package facts

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Event types for fact changes, the payloads of which match facts.py's.
const (
	TypeAdded     = "fact.added"    // data: the whole Fact
	TypeChanged   = "fact.changed"  // data: Change
	TypeLinked    = "fact.linked"   // data: Link
	TypeUnlinked  = "fact.unlinked" // data: Link (rel, to)
	SchemaFact    = "adc://schema/fact/1"
	SchemaFactsPy = "adc://schema/facts-py/1" // a facts.py line, the payload under "data"
)

// Link is a directed link: the owning fact <rel> To.
type Link struct {
	Rel  string `json:"rel"`
	To   string `json:"to"`
	Note string `json:"note,omitempty"`
}

// Fact is one fact's current state.
type Fact struct {
	ID      string   `json:"id"`
	Type    string   `json:"type"`
	Title   string   `json:"title"`
	Status  string   `json:"status"`
	Created string   `json:"created"`
	Updated string   `json:"updated"`
	Links   []Link   `json:"links"`
	Body    string   `json:"body,omitempty"`
	Tags    []string `json:"tags,omitempty"`
	Source  string   `json:"source,omitempty"`
	Anchors []string `json:"anchors,omitempty"`
}

// StatusChange is a change's status part.
type StatusChange struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// UnmarshalJSON also accepts a bare status string, meaning the new status.
func (s *StatusChange) UnmarshalJSON(b []byte) error {
	var to string
	if json.Unmarshal(b, &to) == nil {
		*s = StatusChange{To: to}
		return nil
	}
	type plain StatusChange
	return json.Unmarshal(b, (*plain)(s))
}

// Change is the payload of fact.changed: only the fields that changed.
type Change struct {
	Title   *string       `json:"title,omitempty"`
	Body    *string       `json:"body,omitempty"`
	Status  *StatusChange `json:"status,omitempty"`
	Tags    []string      `json:"tags,omitempty"`
	Anchors []string      `json:"anchors,omitempty"`
	Source  *string       `json:"source,omitempty"`
}

// Empty reports whether nothing changed.
func (c Change) Empty() bool {
	return c.Title == nil && c.Body == nil && c.Status == nil && c.Tags == nil && c.Anchors == nil && c.Source == nil
}

// HasLink reports whether f already has the link.
func (f *Fact) HasLink(rel, to string) bool {
	for _, l := range f.Links {
		if l.Rel == rel && l.To == to {
			return true
		}
	}
	return false
}

// Now formats the current time as facts.py does.
func Now() string { return time.Now().UTC().Truncate(time.Second).Format(time.RFC3339) }

// Book is the facts recorded in one clone, kept so ids can be allocated
// and links checked without asking the lake. It lives next to the
// outbox; the lake holds the full history.
type Book struct {
	Facts map[string]*Fact `json:"facts"`
	// Origin is the outbox stream that added each fact: this clone's, or
	// another clone's whose history "adc fact sync" read from the lake.
	Origin map[string]string `json:"origin,omitempty"`
	// Synced is, per other clone's stream, the highest seq applied.
	Synced map[string]int64 `json:"synced,omitempty"`
	// Conflicts are ids another clone used for a different fact, keyed
	// "<stream>|<id>". That clone's events about the id are not applied.
	Conflicts map[string]Conflict `json:"conflicts,omitempty"`
	// LastSync is when a sync last succeeded; SyncTried when one was last tried.
	LastSync  string `json:"last_sync,omitempty"`
	SyncTried string `json:"sync_tried,omitempty"`
	path      string
}

// Conflict is an id two clones used for different facts.
type Conflict struct {
	ID     string `json:"id"`
	Stream string `json:"stream"` // the other clone's stream
	Theirs string `json:"theirs"` // their title
	Ours   string `json:"ours"`   // the title here
	At     string `json:"at"`     // when they added it
}

// LoadBook reads the book at path; a missing file is an empty book.
func LoadBook(path string) (*Book, error) {
	b := &Book{path: path}
	b.init()
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return b, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, b); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	b.init()
	return b, nil
}

func (b *Book) init() {
	if b.Facts == nil {
		b.Facts = map[string]*Fact{}
	}
	if b.Origin == nil {
		b.Origin = map[string]string{}
	}
	if b.Synced == nil {
		b.Synced = map[string]int64{}
	}
	if b.Conflicts == nil {
		b.Conflicts = map[string]Conflict{}
	}
}

// Save writes the book atomically.
func (b *Book) Save() error {
	if err := os.MkdirAll(filepath.Dir(b.path), 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(b, "", " ")
	if err != nil {
		return err
	}
	tmp := b.path + ".tmp"
	if err := os.WriteFile(tmp, append(raw, '\n'), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, b.path)
}

// NextID allocates the next free id for a type: REQ-001, REQ-002, ...
func (b *Book) NextID(typ string) string {
	p := Types[typ].Prefix
	max := 0
	for id := range b.Facts {
		if pre, num, ok := strings.Cut(id, "-"); ok && pre == p {
			if n, err := strconv.Atoi(num); err == nil && n > max {
				max = n
			}
		}
	}
	return fmt.Sprintf("%s-%03d", p, max+1)
}

// Sorted returns the facts ordered by type prefix and number.
func (b *Book) Sorted() []*Fact {
	out := make([]*Fact, 0, len(b.Facts))
	for _, f := range b.Facts {
		out = append(out, f)
	}
	sort.Slice(out, func(i, j int) bool { return idLess(out[i].ID, out[j].ID) })
	return out
}

func idLess(a, b string) bool {
	pa, na, _ := strings.Cut(a, "-")
	pb, nb, _ := strings.Cut(b, "-")
	if pa != pb {
		return pa < pb
	}
	ia, ea := strconv.Atoi(na)
	ib, eb := strconv.Atoi(nb)
	if ea == nil && eb == nil {
		return ia < ib
	}
	return na < nb
}

// Incoming lists the links that point at id: (from id, rel).
func (b *Book) Incoming(id string) [][2]string {
	var out [][2]string
	for _, f := range b.Sorted() {
		for _, l := range f.Links {
			if l.To == id {
				out = append(out, [2]string{f.ID, l.Rel})
			}
		}
	}
	return out
}

// Apply folds one fact event into the book, as the lake does. kind is the
// short event type; data its payload (for facts.py lines, the inner data).
func (b *Book) Apply(kind, subject string, data json.RawMessage) error {
	switch kind {
	case TypeAdded:
		var f Fact
		if err := json.Unmarshal(data, &f); err != nil {
			return err
		}
		if f.ID == "" {
			f.ID = subject
		}
		b.Facts[f.ID] = &f
	case TypeChanged, "assumption.confirmed", "assumption.rejected":
		// assumption.* carry a status change, and reasons the book does not keep.
		f := b.Facts[subject]
		if f == nil {
			return nil // changed before we saw it added: the lake sorts it out
		}
		var c Change
		if err := json.Unmarshal(data, &c); err != nil {
			return err
		}
		if c.Title != nil {
			f.Title = *c.Title
		}
		if c.Body != nil {
			f.Body = *c.Body
		}
		if c.Status != nil {
			f.Status = c.Status.To
		}
		if c.Tags != nil {
			f.Tags = c.Tags
		}
		if c.Anchors != nil {
			f.Anchors = c.Anchors
		}
		if c.Source != nil {
			f.Source = *c.Source
		}
	case TypeLinked, TypeUnlinked:
		f := b.Facts[subject]
		if f == nil {
			return nil
		}
		var l Link
		if err := json.Unmarshal(data, &l); err != nil {
			return err
		}
		if kind == TypeLinked {
			if !f.HasLink(l.Rel, l.To) {
				f.Links = append(f.Links, l)
			}
		} else {
			kept := f.Links[:0]
			for _, x := range f.Links {
				if x.Rel != l.Rel || x.To != l.To {
					kept = append(kept, x)
				}
			}
			f.Links = kept
		}
	}
	return nil
}
