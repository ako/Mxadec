package adc

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/ako/mxadec/event"
	"github.com/ako/mxadec/ship"
)

const cfgBody = `
[project]
source = "adc://github.com/ako/roosterv2"

[[sink]]
name = "repo-log"
kind = "file"
path = "facts/events.jsonl"
format = "data-only"
`

func newRepo(t *testing.T) (string, *Client) {
	t.Helper()
	t.Setenv("ADC_DISABLED", "")
	t.Setenv("ADC_SINKS", "")
	t.Setenv("ADC_COMMIT", "671364f")
	t.Setenv("ADC_SESSION", "session_test")
	t.Setenv("ADC_ACTOR", "")
	t.Setenv("CLAUDECODE", "1")
	t.Setenv("ADC_BRANCH", "feature/qr")
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".adc.toml"), []byte(cfgBody), 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := Open(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	return dir, c
}

func TestEmitFillsProvenance(t *testing.T) {
	_, c := newRepo(t)
	e, err := c.Emit("assumption.rejected", json.RawMessage(`{"because": "QR must refresh every 30 s"}`), Options{Subject: "ASM-015", Tool: "facts.py/2.1"})
	if err != nil {
		t.Fatal(err)
	}
	if e.Type != "dev.adc.assumption.rejected" || e.Session != "session_test" || e.Actor != "agent" ||
		e.Commit != "671364f" || e.DataSchema != "adc://schema/fact/1" || e.Seq != 1 ||
		e.Tool != "facts.py/2.1 adc/"+Version || e.Classification != "internal" ||
		e.Branch != "feature/qr" || len(e.Worktree) != 16 || e.Stream != c.Outbox.Stream {
		t.Fatalf("%+v", e)
	}
	if e.GlobalID() != "adc://github.com/ako/roosterv2#ASM-015" {
		t.Fatal(e.GlobalID())
	}
	if ps := event.Validate(e); len(ps) != 0 {
		t.Fatal(ps)
	}
}

func TestEmitRedacts(t *testing.T) {
	_, c := newRepo(t)
	e, err := c.Emit("fact.added", map[string]string{"email": "jan@example.com", "title": "x"}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if !e.Redacted || bytes.Contains(e.Data, []byte("jan@")) {
		t.Fatalf("%s", e.Data)
	}
}

func TestDisabled(t *testing.T) {
	t.Setenv("ADC_DISABLED", "1")
	c, err := Open(t.TempDir(), "")
	if err != nil || !c.Disabled() {
		t.Fatal("expected disabled client")
	}
	if e, err := c.Emit("fact.added", nil, Options{}); e != nil || err != nil {
		t.Fatal("disabled emit did something")
	}
	t.Setenv("ADC_DISABLED", "")
	c, err = Open(t.TempDir(), "") // no .adc.toml
	if err != nil || !c.Disabled() {
		t.Fatal("no config should disable")
	}
}

// TestPhase1ExitCriteria: importing the old log twice adds nothing the
// second time, and after switching the producer to emit, the data-only
// file sink keeps facts/events.jsonl byte-identical.
func TestPhase1ExitCriteria(t *testing.T) {
	dir, c := newRepo(t)
	orig, err := os.ReadFile("../testdata/facts-events.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	log := filepath.Join(dir, "facts", "events.jsonl")
	os.MkdirAll(filepath.Dir(log), 0o755)
	os.WriteFile(log, orig, 0o644)

	res, err := c.Import(log)
	if err != nil {
		t.Fatal(err)
	}
	if res.Read != 7 || res.Added != 7 || len(res.Aligned) != 1 {
		t.Fatalf("first import: %+v", res)
	}
	res, err = c.Import(log)
	if err != nil {
		t.Fatal(err)
	}
	if res.Added != 0 || res.Existing != 7 {
		t.Fatalf("second import: %+v", res)
	}

	evs, _ := c.Outbox.Read(1, 0)
	types := []string{"fact.added", "fact.added", "fact.linked", "fact.linked", "fact.changed", "fact.unlinked", "assumption.confirmed"}
	for i, e := range evs {
		if event.ShortType(e.Type) != types[i] {
			t.Fatalf("event %d: type %s", i, e.Type)
		}
	}
	if evs[2].ID == evs[3].ID {
		t.Fatal("identical lines got the same id")
	}
	if evs[0].Subject != "SRC-001" || event.FormatTime(evs[0].Time) != "2026-12-09T20:54:26Z" {
		t.Fatalf("%+v", evs[0])
	}

	// The producer now emits instead of appending.
	next := `{"at": "2026-12-10T14:03:22+00:00", "event": "reject", "id": "ASM-015", "data": {"because": "QR – 30 s"}}`
	if _, err := c.Emit("assumption.rejected", json.RawMessage(next), Options{Subject: "ASM-015"}); err != nil {
		t.Fatal(err)
	}
	s := &ship.Shipper{Cfg: c.Cfg, Outbox: c.Outbox}
	r, err := s.Once(t.Context(), "")
	if err != nil || r[0].Err != nil || r[0].Shipped != 1 {
		t.Fatalf("%+v %v", r, err)
	}
	got, _ := os.ReadFile(log)
	want := append(append([]byte{}, orig...), []byte(next+"\n")...)
	if !bytes.Equal(got, want) {
		t.Fatalf("file changed:\n%s", got)
	}
}

func TestImportEnvelopes(t *testing.T) {
	dir, c := newRepo(t)
	e, _ := c.Build("gate.passed", map[string]int{"errors": 0}, Options{Subject: "verify"})
	b, _ := e.MarshalJSON()
	p := filepath.Join(dir, "export.jsonl")
	os.WriteFile(p, append(b, '\n'), 0o644)
	for i, want := range []int{1, 0} {
		res, err := c.Import(p)
		if err != nil || res.Added != want {
			t.Fatalf("run %d: %+v %v", i, res, err)
		}
	}
	evs, _ := c.Outbox.Read(1, 0)
	if evs[0].ID != e.ID {
		t.Fatal("envelope id not kept")
	}
}

func TestLegacyType(t *testing.T) {
	cases := map[string]string{"add": "dev.adc.fact.added", "reject": "dev.adc.assumption.rejected",
		"assumption.confirmed": "dev.adc.assumption.confirmed", "archive": "dev.adc.fact.archive"}
	for in, want := range cases {
		if got := LegacyType(in); got != want {
			t.Errorf("%s: %s", in, got)
		}
	}
}

// TestImportFoldsAssumptions: assumption.confirmed in facts.py history
// moves the fact's status in the book.
func TestImportFoldsAssumptions(t *testing.T) {
	dir, c := newRepo(t)
	asm := filepath.Join(dir, "asm.jsonl")
	os.WriteFile(asm, []byte(`{"at": "2026-12-11T09:00:00+00:00", "event": "add", "id": "ASM-009", "data": {"id": "ASM-009", "type": "assumption", "title": "t", "status": "open", "links": []}}
{"at": "2026-12-11T09:01:00+00:00", "event": "assumption.confirmed", "id": "ASM-009", "data": {"status": {"from": "open", "to": "confirmed"}, "by": "po"}}
`), 0o644)
	if _, err := c.Import(asm); err != nil {
		t.Fatal(err)
	}
	if b, _ := c.Book(); b.Facts["ASM-009"] == nil || b.Facts["ASM-009"].Status != "confirmed" {
		t.Fatalf("assumption.confirmed not folded into the book: %+v", b.Facts["ASM-009"])
	}
}
