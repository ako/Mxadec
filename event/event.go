// Package event defines the adc event envelope: a CloudEvents 1.0 JSON
// object in structured mode, with adc extension attributes for provenance.
package event

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
)

// SpecVersion is the CloudEvents version every adc event carries.
const SpecVersion = "1.0"

// TypePrefix is the reverse-DNS prefix of adc event types.
const TypePrefix = "dev.adc."

// Event is one adc event. Data holds the producer's payload as raw JSON;
// its bytes are kept exactly as given, so a data-only sink can reproduce
// the producer's original line.
type Event struct {
	SpecVersion     string
	ID              string
	Source          string
	Type            string
	Subject         string
	Time            time.Time
	DataSchema      string
	DataContentType string

	// adc extension attributes.
	Session        string // adcsession
	Actor          string // adcactor
	Commit         string // adccommit
	Tool           string // adctool
	Seq            int64  // adcseq, assigned by the outbox; ordered within Stream
	Stream         string // adcstream, the outbox that assigned Seq
	Branch         string // adcbranch, git branch at emit time
	Worktree       string // adcworktree, random id of the emitting worktree
	Redacted       bool   // adcredacted
	Classification string // adcclassification

	// Extensions holds any other attributes, passed through untouched.
	Extensions map[string]json.RawMessage

	Data json.RawMessage
}

var known = map[string]bool{
	"specversion": true, "id": true, "source": true, "type": true, "subject": true,
	"time": true, "dataschema": true, "datacontenttype": true, "data": true,
	"adcsession": true, "adcactor": true, "adccommit": true, "adctool": true,
	"adcseq": true, "adcredacted": true, "adcclassification": true,
	"adcstream": true, "adcbranch": true, "adcworktree": true,
}

// MarshalJSON writes the envelope with attributes in a fixed order and data
// last. Data bytes are copied verbatim unless they span several lines, in
// which case they are compacted so the event fits on one JSONL line.
func (e *Event) MarshalJSON() ([]byte, error) {
	var b bytes.Buffer
	b.WriteByte('{')
	first := true
	field := func(k string, v any) error {
		if !first {
			b.WriteByte(',')
		}
		first = false
		b.WriteString(`"` + k + `":`)
		return writeJSON(&b, v)
	}
	str := func(k, v string) error {
		if v == "" {
			return nil
		}
		return field(k, v)
	}
	if err := field("specversion", nz(e.SpecVersion, SpecVersion)); err != nil {
		return nil, err
	}
	for _, kv := range [][2]string{{"id", e.ID}, {"source", e.Source}, {"type", e.Type}, {"subject", e.Subject}} {
		if err := str(kv[0], kv[1]); err != nil {
			return nil, err
		}
	}
	if !e.Time.IsZero() {
		if err := field("time", FormatTime(e.Time)); err != nil {
			return nil, err
		}
	}
	for _, kv := range [][2]string{
		{"dataschema", e.DataSchema}, {"datacontenttype", e.DataContentType},
		{"adcsession", e.Session}, {"adcactor", e.Actor}, {"adcbranch", e.Branch},
		{"adccommit", e.Commit}, {"adctool", e.Tool}, {"adcclassification", e.Classification},
		{"adcworktree", e.Worktree}, {"adcstream", e.Stream},
	} {
		if err := str(kv[0], kv[1]); err != nil {
			return nil, err
		}
	}
	if e.Seq > 0 {
		if err := field("adcseq", e.Seq); err != nil {
			return nil, err
		}
	}
	if e.Redacted {
		if err := field("adcredacted", true); err != nil {
			return nil, err
		}
	}
	keys := make([]string, 0, len(e.Extensions))
	for k := range e.Extensions {
		if !known[k] {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		if err := field(k, oneLine(e.Extensions[k])); err != nil {
			return nil, err
		}
	}
	if len(e.Data) > 0 {
		if err := field("data", oneLine(e.Data)); err != nil {
			return nil, err
		}
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

// UnmarshalJSON reads an envelope, keeping data and unknown attributes raw.
func (e *Event) UnmarshalJSON(p []byte) error {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(p, &m); err != nil {
		return err
	}
	*e = Event{}
	var err error
	get := func(k string, dst *string) {
		if v, ok := m[k]; ok && err == nil {
			if e2 := json.Unmarshal(v, dst); e2 != nil {
				err = fmt.Errorf("attribute %q: %w", k, e2)
			}
		}
	}
	get("specversion", &e.SpecVersion)
	get("id", &e.ID)
	get("source", &e.Source)
	get("type", &e.Type)
	get("subject", &e.Subject)
	get("dataschema", &e.DataSchema)
	get("datacontenttype", &e.DataContentType)
	get("adcsession", &e.Session)
	get("adcactor", &e.Actor)
	get("adccommit", &e.Commit)
	get("adctool", &e.Tool)
	get("adcclassification", &e.Classification)
	get("adcstream", &e.Stream)
	get("adcbranch", &e.Branch)
	get("adcworktree", &e.Worktree)
	var ts string
	get("time", &ts)
	if err != nil {
		return err
	}
	if ts != "" {
		t, perr := time.Parse(time.RFC3339Nano, ts)
		if perr != nil {
			return fmt.Errorf("attribute \"time\": %w", perr)
		}
		e.Time = t
	}
	if v, ok := m["adcseq"]; ok {
		if err := json.Unmarshal(v, &e.Seq); err != nil {
			return fmt.Errorf("attribute \"adcseq\": %w", err)
		}
	}
	if v, ok := m["adcredacted"]; ok {
		if err := json.Unmarshal(v, &e.Redacted); err != nil {
			return fmt.Errorf("attribute \"adcredacted\": %w", err)
		}
	}
	if v, ok := m["data"]; ok {
		e.Data = v
	}
	for k, v := range m {
		if !known[k] {
			if e.Extensions == nil {
				e.Extensions = map[string]json.RawMessage{}
			}
			e.Extensions[k] = v
		}
	}
	return nil
}

// FormatTime renders t as RFC 3339 in UTC.
func FormatTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

// QualifyType adds the adc prefix to a short type name such as
// "fact.added". Types that already carry the prefix are returned as is.
func QualifyType(t string) string {
	if strings.HasPrefix(t, TypePrefix) {
		return t
	}
	return TypePrefix + t
}

// ShortType strips the adc prefix: "dev.adc.fact.added" -> "fact.added".
func ShortType(t string) string {
	return strings.TrimPrefix(t, TypePrefix)
}

// Family returns the first segment of the short type: "fact" for
// "dev.adc.fact.added".
func Family(t string) string {
	s := ShortType(t)
	if i := strings.IndexByte(s, '.'); i >= 0 {
		return s[:i]
	}
	return s
}

// DefaultDataSchema returns the schema URI for a type family. Assumptions
// share the fact schema, as in the proposal's example.
func DefaultDataSchema(t string) string {
	f := Family(t)
	if f == "assumption" {
		f = "fact"
	}
	return "adc://schema/" + f + "/1"
}

// StreamKey identifies the sequence an event's adcseq belongs to:
// source and stream. Order and gap checks apply within one key.
func (e *Event) StreamKey() string { return e.Source + " " + e.Stream }

// GlobalID returns the cross-project id of the event's subject,
// for example adc://github.com/ako/roosterv2#SLC-005.
func (e *Event) GlobalID() string {
	if e.Subject == "" {
		return ""
	}
	return e.Source + "#" + e.Subject
}

func nz(s, def string) string {
	if s == "" {
		return def
	}
	return s
}

func writeJSON(b *bytes.Buffer, v any) error {
	if raw, ok := v.(json.RawMessage); ok {
		b.Write(raw)
		return nil
	}
	enc := json.NewEncoder(b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return err
	}
	b.Truncate(b.Len() - 1) // drop Encode's trailing newline
	return nil
}

// oneLine returns raw unchanged when it has no line breaks, and a compacted
// copy otherwise.
func oneLine(raw json.RawMessage) json.RawMessage {
	raw = bytes.TrimSpace(raw)
	if bytes.IndexByte(raw, '\n') < 0 && bytes.IndexByte(raw, '\r') < 0 {
		return raw
	}
	var c bytes.Buffer
	if err := json.Compact(&c, raw); err != nil {
		return raw
	}
	return c.Bytes()
}
