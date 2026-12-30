package cli

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ako/mxadec/facts"
	"github.com/ako/mxadec/receiver"
)

// clone makes a working copy of one project with its own outbox, shipping
// to and syncing from lakeURL.
func clone(t *testing.T, lakeURL string) string {
	t.Helper()
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, ".adc.toml"), []byte(fmt.Sprintf(`
[project]
source = "adc://github.com/acme/billing"

[[sink]]
name = "lake"
kind = "http"
url = %q
sync = "adc"
`, lakeURL)), 0o644)
	return dir
}

func book(t *testing.T, dir string) *facts.Book {
	t.Helper()
	b, err := facts.LoadBook(filepath.Join(dir, ".adc", "facts.json"))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestFactSyncAcrossClones: three clones of one project. Ids allocated in
// one continue after those the lake has from the others; a clone that
// could not sync and reused an id is reported, and its events about that
// id are kept out; newer changes win over older ones.
func TestFactSyncAcrossClones(t *testing.T) {
	for _, k := range []string{"ADC_DISABLED", "ADC_SINKS", "ADC_CONFIG", "ADC_SESSION", "CLAUDE_CODE_SESSION_ID"} {
		t.Setenv(k, "")
	}
	rcv, _ := receiver.New(filepath.Join(t.TempDir(), "lake.jsonl"))
	var reads atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			reads.Add(1)
		}
		rcv.ServeHTTP(w, r)
	}))
	defer srv.Close()

	a, b, c := clone(t, srv.URL), clone(t, srv.URL), clone(t, srv.URL)

	mustRun(t, a, "", "fact", "add", "requirement", "A clerk can void an invoice")
	mustRun(t, a, "", "fact", "add", "requirement", "Manager sees a void report")
	mustRun(t, a, "", "fact", "set", "REQ-001", "-s", "built")
	mustRun(t, a, "", "ship", "--once")

	// B has never synced: adding a fact reads A's first.
	if id := strings.TrimSpace(mustRun(t, b, "", "fact", "add", "requirement", "Invoices export to the ledger")); id != "REQ-003" {
		t.Fatalf("B allocated %s, want REQ-003", id)
	}
	if got := book(t, b).Facts["REQ-001"]; got == nil || got.Status != "built" {
		t.Fatalf("B's book lacks A's REQ-001 as built: %+v", got)
	}
	mustRun(t, b, "", "fact", "link", "REQ-003", "depends_on", "REQ-001") // A's fact is known in B
	mustRun(t, b, "", "fact", "set", "REQ-002", "-s", "verified")
	before := reads.Load()
	mustRun(t, b, "", "fact", "add", "test", "Export round-trip", "-l", "verifies:REQ-003")
	if reads.Load() != before {
		t.Fatal("a second add within SyncMaxAge read the lake again")
	}
	mustRun(t, b, "", "ship", "--once")

	// C works offline and reuses REQ-001 for something else.
	mustRun(t, c, "", "fact", "add", "requirement", "Invoices carry a QR code", "--no-sync")
	mustRun(t, c, "", "ship", "--once")
	code, out, e := run(t, c, "", "fact", "sync")
	if code != 0 || !strings.Contains(e, `REQ-001  here: "Invoices carry a QR code"`) || !strings.Contains(e, `"A clerk can void an invoice"`) {
		t.Fatalf("C sync: %d %q %q", code, out, e)
	}
	if bc := book(t, c); bc.Facts["REQ-001"].Title != "Invoices carry a QR code" || bc.Facts["REQ-003"] == nil || bc.Facts["TST-001"] == nil {
		t.Fatalf("C's book after sync: %+v", bc.Facts)
	}
	if id := strings.TrimSpace(mustRun(t, c, "", "fact", "add", "requirement", "Next one", "--no-sync")); id != "REQ-004" {
		t.Fatalf("C allocated %s after sync, want REQ-004", id)
	}
	// B changes A's REQ-001; C, whose REQ-001 is another fact, leaves it alone.
	mustRun(t, b, "", "fact", "set", "REQ-001", "-s", "verified")
	mustRun(t, b, "", "ship", "--once")
	mustRun(t, c, "", "fact", "sync")
	if st := book(t, c).Facts["REQ-001"].Status; st != "accepted" {
		t.Fatalf("B's change to A's REQ-001 reached C's REQ-001: %s", st)
	}

	// A learns B's work; A's own older status for REQ-002 does not undo B's newer one.
	out = mustRun(t, a, "", "fact", "sync")
	if !strings.Contains(out, "from 2 other clone(s)") || !strings.Contains(out, "REQ-003") {
		t.Fatalf("A sync: %s", out)
	}
	ba := book(t, a)
	if ba.Facts["REQ-002"].Status != "verified" || !ba.Facts["REQ-003"].HasLink("depends_on", "REQ-001") {
		t.Fatalf("A's book: REQ-002 %+v, REQ-003 %+v", ba.Facts["REQ-002"], ba.Facts["REQ-003"])
	}
	if ba.Facts["REQ-001"].Title != "A clerk can void an invoice" || len(ba.Conflicts) != 1 {
		t.Fatalf("A's REQ-001 or conflicts wrong: %+v %+v", ba.Facts["REQ-001"], ba.Conflicts)
	}
	// Syncing again changes nothing.
	if out := mustRun(t, a, "", "fact", "sync"); !strings.Contains(out, "applied 0") {
		t.Fatalf("second sync: %s", out)
	}
}

func TestFactAddSurvivesUnreachableLake(t *testing.T) {
	for _, k := range []string{"ADC_DISABLED", "ADC_SINKS", "ADC_CONFIG"} {
		t.Setenv(k, "")
	}
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close() // nothing listens there now
	dir := clone(t, url)
	code, out, e := run(t, dir, "", "fact", "add", "requirement", "Works offline")
	if code != 0 || strings.TrimSpace(out) != "REQ-001" || !strings.Contains(e, "may clash") {
		t.Fatalf("%d %q %q", code, out, e)
	}
	// The failed attempt is remembered, so the next add does not wait again.
	code, _, e = run(t, dir, "", "fact", "add", "requirement", "Second")
	if code != 0 || e != "" {
		t.Fatalf("second add: %d %q", code, e)
	}
	if code, _, _ := run(t, dir, "", "fact", "sync"); code == 0 {
		t.Fatal("explicit sync to an unreachable lake succeeded")
	}
}
