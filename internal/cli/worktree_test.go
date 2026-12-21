package cli

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/ako/mxadec/event"
	"github.com/ako/mxadec/receiver"
	"github.com/ako/mxadec/ship"
)

func git(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
}

func readEvents(t *testing.T, p string) []*event.Event {
	t.Helper()
	f, err := os.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []*event.Event
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var e event.Event
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			t.Fatal(err)
		}
		out = append(out, &e)
	}
	return out
}

func status(t *testing.T, dir string) ship.Status {
	t.Helper()
	code, out, e := run(t, dir, "", "status", "--json")
	if code != 0 {
		t.Fatalf("status in %s: %s", dir, e)
	}
	var st ship.Status
	if err := json.Unmarshal([]byte(out), &st); err != nil {
		t.Fatal(err)
	}
	return st
}

// TestParallelWorktrees: agents in three worktrees of one clone emit at
// the same time. They share one outbox with one gap-free sequence; each
// event names its worktree and branch; the remote sink gets every event
// once; each worktree's tracked log gets only its own events.
func TestParallelWorktrees(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
	for _, k := range []string{"ADC_DISABLED", "ADC_SINKS", "ADC_CONFIG", "ADC_BRANCH", "ADC_COMMIT"} {
		t.Setenv(k, "")
	}
	lake := filepath.Join(t.TempDir(), "lake.jsonl")
	rcv, _ := receiver.New(lake)
	srv := httptest.NewServer(rcv)
	defer srv.Close()

	base := t.TempDir()
	main := filepath.Join(base, "main")
	os.MkdirAll(filepath.Join(main, "facts"), 0o755)
	git(t, main, "init", "-q", "-b", "main")
	os.WriteFile(filepath.Join(main, ".adc.toml"), []byte(fmt.Sprintf(`
[project]
source = "adc://github.com/ako/demo"

[[sink]]
name = "repo-log"
kind = "file"
path = "facts/events.jsonl"
format = "data-only"

[[sink]]
name = "lake"
kind = "http"
url = %q
`, srv.URL)), 0o644)
	os.WriteFile(filepath.Join(main, "facts", "events.jsonl"), nil, 0o644)
	git(t, main, "add", ".")
	git(t, main, "commit", "-q", "-m", "init")
	wtA, wtB := filepath.Join(base, "wt-a"), filepath.Join(base, "wt-b")
	git(t, main, "worktree", "add", "-q", "-b", "feature-a", wtA)
	git(t, main, "worktree", "add", "-q", "-b", "feature-b", wtB)

	dirs := map[string]string{"main": main, "feature-a": wtA, "feature-b": wtB}
	var wg sync.WaitGroup
	for branch, dir := range dirs {
		for i := 0; i < 5; i++ {
			wg.Add(1)
			go func(branch, dir string, i int) {
				defer wg.Done()
				data := fmt.Sprintf(`{"branch": %q, "n": %d}`, branch, i)
				if code, _, e := run(t, dir, "", "emit", "fact.added", "--subject", "SLC-001", "--data", data); code != 0 {
					t.Errorf("emit in %s: %s", branch, e)
				}
			}(branch, dir, i)
		}
	}
	wg.Wait()

	// One outbox, in the clone's git directory, seen the same from every worktree.
	sts := map[string]ship.Status{}
	for b, d := range dirs {
		sts[b] = status(t, d)
	}
	wantOutbox := filepath.Join(main, ".git", "adc", "outbox")
	if real, _ := filepath.EvalSymlinks(sts["feature-a"].Outbox); real != mustReal(t, wantOutbox) || !sts["feature-a"].Shared {
		t.Fatalf("outbox %s, want %s", sts["feature-a"].Outbox, wantOutbox)
	}
	if sts["main"].Stream != sts["feature-a"].Stream || sts["main"].LastSeq != 15 {
		t.Fatalf("streams %s/%s, last seq %d", sts["main"].Stream, sts["feature-a"].Stream, sts["main"].LastSeq)
	}
	if sts["main"].Worktree == sts["feature-a"].Worktree || sts["feature-a"].Worktree == sts["feature-b"].Worktree {
		t.Fatal("worktrees share an id")
	}

	// Ship from feature-a: the lake gets everything, feature-a's log only its own.
	if code, out, e := run(t, wtA, "", "ship", "--once"); code != 0 {
		t.Fatalf("ship: %s %s", out, e)
	}
	got := readEvents(t, lake)
	if len(got) != 15 {
		t.Fatalf("lake has %d events", len(got))
	}
	var seqs []int
	for _, e := range got {
		seqs = append(seqs, int(e.Seq))
		var d struct{ Branch string }
		json.Unmarshal(e.Data, &d)
		if e.Branch != d.Branch || e.Worktree != sts[d.Branch].Worktree || e.Stream != sts["main"].Stream {
			b, _ := e.MarshalJSON()
			t.Fatalf("event from %s carries branch %q worktree %q: %s", d.Branch, e.Branch, e.Worktree, b)
		}
	}
	sort.Ints(seqs)
	for i, s := range seqs {
		if s != i+1 {
			t.Fatalf("sequence not gap-free: %v", seqs)
		}
	}
	checkLog := func(dir, branch string, want int) {
		t.Helper()
		b, _ := os.ReadFile(filepath.Join(dir, "facts", "events.jsonl"))
		lines := strings.Fields(strings.ReplaceAll(string(b), " ", ""))
		if len(lines) != want {
			t.Fatalf("%s log has %d lines, want %d:\n%s", branch, len(lines), want, b)
		}
		for _, l := range lines {
			if !strings.Contains(l, `"branch":"`+branch+`"`) {
				t.Fatalf("%s log holds %s", branch, l)
			}
		}
	}
	checkLog(wtA, "feature-a", 5)
	checkLog(wtB, "feature-b", 0)
	checkLog(main, "main", 0)

	// Shipping from feature-b sends nothing new to the lake, and fills b's log.
	code, out, _ := run(t, wtB, "", "ship", "--once")
	if code != 0 || !strings.Contains(out, "lake: shipped 0") || !strings.Contains(out, "repo-log: shipped 5") {
		t.Fatalf("ship from b: %s", out)
	}
	checkLog(wtB, "feature-b", 5)
	if n := len(readEvents(t, lake)); n != 15 {
		t.Fatalf("lake grew to %d", n)
	}

	// main has not shipped its log yet; status says so, per worktree.
	st := status(t, main)
	for _, s := range st.Sinks {
		if s.Name == "repo-log" && s.Waiting != 5 {
			t.Fatalf("main repo-log waiting %d, want 5", s.Waiting)
		}
		if s.Name == "lake" && s.Waiting != 0 {
			t.Fatalf("lake waiting %d", s.Waiting)
		}
	}
	if len(st.Worktrees) != 2 {
		t.Fatalf("registered worktrees: %+v", st.Worktrees)
	}
}

func mustReal(t *testing.T, p string) string {
	t.Helper()
	r, err := filepath.EvalSymlinks(p)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
