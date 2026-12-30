package cli

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ako/mxadec/event"
	"github.com/ako/mxadec/facts"
)

func factRepo(t *testing.T) string {
	t.Helper()
	t.Setenv("ADC_DISABLED", "")
	t.Setenv("ADC_SINKS", "")
	t.Setenv("ADC_CONFIG", "")
	t.Setenv("ADC_SESSION", "s-1")
	dir := t.TempDir()
	if code, _, e := run(t, dir, "", "init", "--source", "adc://github.com/ako/demo"); code != 0 {
		t.Fatal(e)
	}
	return dir
}

func mustRun(t *testing.T, dir, stdin string, args ...string) string {
	t.Helper()
	code, out, e := run(t, dir, stdin, args...)
	if code != 0 {
		t.Fatalf("adc %s: exit %d\n%s%s", strings.Join(args, " "), code, out, e)
	}
	return out
}

func TestFactLifecycle(t *testing.T) {
	dir := factRepo(t)
	if id := strings.TrimSpace(mustRun(t, dir, "", "fact", "add", "source", "Invoicing PRD v2", "-a", "docs/prd.md")); id != "SRC-001" {
		t.Fatalf("source id %q", id)
	}
	batch := `{"facts": [
	  {"alias": "clerk", "type": "persona", "title": "Billing clerk", "links": ["derived_from:SRC-001"]},
	  {"alias": "r1", "type": "requirement", "title": "Clerk can void an invoice",
	   "body": "Read as: void, not delete; history stays.", "links": ["derived_from:SRC-001", "concerns:@clerk"]},
	  {"alias": "sec", "type": "rule", "title": "Only the invoice owner may void it", "tags": ["security"],
	   "links": ["constrains:@r1"]},
	  {"alias": "cmp", "type": "component", "title": "Invoicing module", "anchors": ["Invoicing/"]},
	  {"alias": "t1", "type": "test", "title": "Voiding keeps history", "links": [{"rel": "verifies", "to": "@r1", "note": "unit"}]}
	],
	"links": [{"from": "@cmp", "rel": "implements", "to": "@r1"},
	          {"from": "@cmp", "rel": "implements", "to": "@sec"}]}`
	out := mustRun(t, dir, batch, "fact", "batch", "-")
	for _, want := range []string{"PER-001\t@clerk", "REQ-001\t@r1", "RUL-001\t@sec", "CMP-001\t@cmp", "TST-001\t@t1"} {
		if !strings.Contains(out, want) {
			t.Fatalf("batch output lacks %q:\n%s", want, out)
		}
	}
	mustRun(t, dir, "", "fact", "set", "CMP-001", "-s", "built", "-a", "Invoicing/VoidInvoice")
	mustRun(t, dir, "", "fact", "set", "TST-001", "-s", "passing")
	if out := mustRun(t, dir, "", "fact", "set", "REQ-001", "--status", "verified"); out != "REQ-001: accepted -> verified\n" {
		t.Fatalf("set output %q", out)
	}
	if _, _, e := run(t, dir, "", "fact", "set", "REQ-001", "-s", "verified"); !strings.Contains(e, "unchanged") {
		t.Fatalf("no-op set: %q", e)
	}
	mustRun(t, dir, "", "fact", "link", "TST-001", "relates_to", "RUL-001")
	if _, _, e := run(t, dir, "", "fact", "link", "TST-001", "relates_to", "RUL-001"); !strings.Contains(e, "already recorded") {
		t.Fatalf("duplicate link: %q", e)
	}
	mustRun(t, dir, "", "fact", "unlink", "TST-001", "relates_to", "RUL-001")

	show := mustRun(t, dir, "", "fact", "show", "REQ-001")
	for _, want := range []string{"[verified]", "void, not delete", "concerns PER-001", "TST-001 verifies", "CMP-001 implements", "RUL-001 constrains"} {
		if !strings.Contains(show, want) {
			t.Fatalf("show lacks %q:\n%s", want, show)
		}
	}
	if out := mustRun(t, dir, "", "fact", "list", "--tag", "security"); !strings.HasPrefix(out, "RUL-001") || strings.Count(out, "\n") != 1 {
		t.Fatalf("list --tag: %q", out)
	}

	// Mistakes are refused before anything is written.
	for _, bad := range [][]string{
		{"fact", "add", "requirment", "typo"},
		{"fact", "add", "test", "x", "-s", "green"},
		{"fact", "add", "test", "x", "-l", "verifies:REQ-099"},
		{"fact", "add", "test", "x", "-l", "checks:REQ-001"},
		{"fact", "link", "NOPE-001", "verifies", "REQ-001"},
	} {
		if code, _, _ := run(t, dir, "", bad...); code == 0 {
			t.Fatalf("accepted: %v", bad)
		}
	}
	// Another project's fact is named by global id.
	mustRun(t, dir, "", "fact", "link", "REQ-001", "depends_on", "adc://github.com/acme/ledger#REQ-004")

	// Every change is an event, and folding the events gives the book.
	mustRun(t, dir, "", "ship", "--once")
	evs := readEvents(t, filepath.Join(dir, ".adc", "events.jsonl"))
	counts := map[string]int{}
	lake, _ := facts.LoadBook(filepath.Join(t.TempDir(), "none.json"))
	for _, e := range evs {
		counts[event.ShortType(e.Type)]++
		if e.DataSchema != facts.SchemaFact || e.Subject == "" || e.Session != "s-1" {
			t.Fatalf("bad fact event: %+v", e)
		}
		if err := lake.Apply(event.ShortType(e.Type), e.Subject, e.Data); err != nil {
			t.Fatal(err)
		}
	}
	if counts["fact.added"] != 6 || counts["fact.changed"] != 3 || counts["fact.linked"] != 4 || counts["fact.unlinked"] != 1 {
		t.Fatalf("event counts %v", counts)
	}
	var book struct{ Facts map[string]*facts.Fact }
	raw, err := os.ReadFile(filepath.Join(dir, ".adc", "facts.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &book); err != nil {
		t.Fatal(err)
	}
	for id, f := range book.Facts {
		g := lake.Facts[id]
		if g == nil || g.Status != f.Status || len(g.Links) != len(f.Links) || len(g.Anchors) != len(f.Anchors) {
			t.Fatalf("%s: book %+v, folded events %+v", id, f, g)
		}
	}
}

func TestFactTypesCoversVocabulary(t *testing.T) {
	if len(sortedTypes()) != len(facts.Types) || len(sortedRels()) != len(facts.Rels) {
		t.Fatal("fact types listing is out of step with the vocabulary")
	}
	for _, ty := range sortedTypes() {
		if _, ok := facts.Types[ty]; !ok {
			t.Fatal(ty)
		}
	}
	for _, r := range sortedRels() {
		if _, ok := facts.Rels[r]; !ok {
			t.Fatal(r)
		}
	}
}

func TestFactNeedsConfig(t *testing.T) {
	t.Setenv("ADC_CONFIG", "")
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", "")
	code, _, e := run(t, t.TempDir(), "", "fact", "add", "requirement", "x")
	if code == 0 || !strings.Contains(e, "not recorded") {
		t.Fatalf("%d %q", code, e)
	}
}
