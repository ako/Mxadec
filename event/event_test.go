package event

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestULIDRoundTrip(t *testing.T) {
	now := time.Date(2026, 12, 10, 14, 3, 22, 0, time.UTC)
	u := NewULID(now)
	s := u.String()
	if len(s) != 26 {
		t.Fatalf("len %d", len(s))
	}
	p, err := ParseULID(s)
	if err != nil {
		t.Fatal(err)
	}
	if p != u {
		t.Fatalf("round trip: %s != %s", p, u)
	}
	if !p.Time().Equal(now) {
		t.Fatalf("time %v", p.Time())
	}
}

func TestULIDMonotonic(t *testing.T) {
	now := time.Now()
	prev := NewULID(now).String()
	for i := 0; i < 1000; i++ {
		next := NewULID(now).String()
		if next <= prev {
			t.Fatalf("not increasing: %s then %s", prev, next)
		}
		prev = next
	}
}

func TestULIDKnownValue(t *testing.T) {
	// All-zero and all-ones edge cases.
	var z ULID
	if z.String() != "00000000000000000000000000" {
		t.Fatal(z.String())
	}
	var o ULID
	for i := range o {
		o[i] = 0xff
	}
	if o.String() != "7ZZZZZZZZZZZZZZZZZZZZZZZZZ" {
		t.Fatal(o.String())
	}
	if _, err := ParseULID("8ZZZZZZZZZZZZZZZZZZZZZZZZZ"); err == nil {
		t.Fatal("overflow accepted")
	}
}

func TestDeterministicULID(t *testing.T) {
	ts := time.Date(2026, 12, 9, 20, 54, 26, 0, time.UTC)
	a := DeterministicULID(ts, []byte("x"))
	b := DeterministicULID(ts, []byte("x"))
	c := DeterministicULID(ts, []byte("y"))
	if a != b || a == c {
		t.Fatal("determinism broken")
	}
}

func TestMarshalKeepsDataBytes(t *testing.T) {
	data := `{"at": "2026-12-09T20:54:26+00:00", "title": "Mijn Roostercommissie – App <opzet> & co"}`
	e := &Event{ID: "01JF3K7Q9X2M4T8VYB6N0RZC5D", Source: "adc://x", Type: "dev.adc.fact.added",
		Time: time.Date(2026, 12, 10, 14, 3, 22, 0, time.UTC), Seq: 3, Data: json.RawMessage(data)}
	// Call MarshalJSON directly: json.Marshal re-compacts and HTML-escapes
	// a Marshaler's output, which would change the data bytes.
	b, err := e.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"data":`+data+`}`) {
		t.Fatalf("data bytes changed: %s", b)
	}
	var back Event
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if string(back.Data) != data || back.Seq != 3 || back.Type != e.Type {
		t.Fatalf("round trip: %+v", back)
	}
}

func TestMarshalCompactsMultiLineData(t *testing.T) {
	e := &Event{ID: "x", Data: json.RawMessage("{\n  \"a\": 1\n}")}
	b, _ := e.MarshalJSON()
	if strings.Contains(string(b), "\n") {
		t.Fatalf("newline kept: %q", b)
	}
}

func TestParallelWorkAttributesRoundTrip(t *testing.T) {
	e := &Event{ID: "a", Source: "adc://x", Type: "dev.adc.x", Seq: 4, Stream: "s1", Branch: "feature/qr", Worktree: "w1"}
	b, _ := e.MarshalJSON()
	var back Event
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if back.Stream != "s1" || back.Branch != "feature/qr" || back.Worktree != "w1" || len(back.Extensions) != 0 {
		t.Fatalf("%s -> %+v", b, back)
	}
}

func TestUnknownExtensionsPassThrough(t *testing.T) {
	in := `{"specversion":"1.0","id":"a","source":"adc://x","type":"dev.adc.x","zzext":{"k":1},"data":{}}`
	var e Event
	if err := json.Unmarshal([]byte(in), &e); err != nil {
		t.Fatal(err)
	}
	out, _ := e.MarshalJSON()
	if !strings.Contains(string(out), `"zzext":{"k":1}`) {
		t.Fatalf("extension lost: %s", out)
	}
}

func TestValidate(t *testing.T) {
	e := &Event{SpecVersion: "1.0", ID: NewULID(time.Now()).String(), Source: "adc://github.com/a/b",
		Type: "dev.adc.fact.added", Time: time.Now().UTC(), DataSchema: "adc://schema/fact/1", Data: json.RawMessage(`{}`)}
	if ps := Validate(e); len(ps) != 0 {
		t.Fatalf("unexpected problems: %v", ps)
	}
	e.Source = "not a uri"
	e.SpecVersion = "0.3"
	if ps := Validate(e); !HasErrors(ps) {
		t.Fatal("expected errors")
	}
}

func TestTypeHelpers(t *testing.T) {
	if QualifyType("fact.added") != "dev.adc.fact.added" || QualifyType("dev.adc.gate.passed") != "dev.adc.gate.passed" {
		t.Fatal("QualifyType")
	}
	if DefaultDataSchema("dev.adc.assumption.rejected") != "adc://schema/fact/1" {
		t.Fatal("assumption schema")
	}
	if DefaultDataSchema("gate.passed") != "adc://schema/gate/1" {
		t.Fatal("gate schema")
	}
}
