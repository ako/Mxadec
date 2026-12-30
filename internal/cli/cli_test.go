package cli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func run(t *testing.T, dir string, stdin string, args ...string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := Run(Env{Stdin: strings.NewReader(stdin), Stdout: &out, Stderr: &errb, Dir: dir, Ctx: context.Background()}, args)
	return code, out.String(), errb.String()
}

func TestEndToEnd(t *testing.T) {
	t.Setenv("ADC_DISABLED", "")
	t.Setenv("ADC_SINKS", "")
	t.Setenv("ADC_CONFIG", "")
	dir := t.TempDir()
	if code, _, e := run(t, dir, "", "init", "--source", "adc://github.com/ako/demo"); code != 0 {
		t.Fatal(e)
	}
	gi, _ := os.ReadFile(filepath.Join(dir, ".gitignore"))
	if !strings.Contains(string(gi), ".adc/") {
		t.Fatal("gitignore not updated")
	}
	code, out, e := run(t, dir, `{"kind":"verify","errors":0}`, "emit", "gate.passed", "--subject", "verify", "--data", "@-")
	if code != 0 || len(strings.TrimSpace(out)) != 26 {
		t.Fatalf("emit: %d %q %q", code, out, e)
	}
	if code, _, e := run(t, dir, "", "emit", "fact.added", "--data", "{bad"); code == 0 || !strings.Contains(e, "not valid JSON") {
		t.Fatalf("bad data accepted: %q", e)
	}
	code, out, e = run(t, dir, "", "ship", "--once")
	if code != 0 || !strings.Contains(out, "repo-log: shipped 1") {
		t.Fatalf("ship: %d %q %q", code, out, e)
	}
	code, out, _ = run(t, dir, "", "status", "--json")
	if code != 0 || !strings.Contains(out, `"waiting": 0`) {
		t.Fatalf("status: %s", out)
	}
	code, out, _ = run(t, dir, "", "tail", "--follow=false", "--type", "gate.*", "--format", "short")
	if code != 0 || !strings.Contains(out, "gate.passed") {
		t.Fatalf("tail: %s", out)
	}
	code, out, _ = run(t, dir, "", "validate")
	if code != 0 || !strings.Contains(out, "0 error(s)") {
		t.Fatalf("validate: %s", out)
	}
	code, out, _ = run(t, dir, "", "validate", filepath.Join(dir, ".adc", "events.jsonl"))
	if code != 0 {
		t.Fatalf("validate file: %s", out)
	}
	code, out, _ = run(t, dir, "", "replay", "--sink", "repo-log", "--from", "start")
	if code != 0 || !strings.Contains(out, "resend from seq 1") {
		t.Fatalf("replay: %s", out)
	}
}

func TestEmitWithoutConfigIsNoop(t *testing.T) {
	t.Setenv("ADC_CONFIG", "")
	code, out, _ := run(t, t.TempDir(), "", "emit", "fact.added")
	if code != 0 || out != "" {
		t.Fatalf("%d %q", code, out)
	}
}

func TestFlagsAfterPositional(t *testing.T) {
	t.Setenv("ADC_CONFIG", "")
	dir := t.TempDir()
	run(t, dir, "", "init", "--source", "adc://x/y")
	code, out, e := run(t, dir, "", "emit", "fact.added", "--subject", "SLC-1", "--print")
	if code != 0 || !strings.Contains(out, `"subject":"SLC-1"`) {
		t.Fatalf("%q %q", out, e)
	}
}

func TestSourceFromRemote(t *testing.T) {
	cases := map[string]string{
		"git@github.com:ako/RoosterV2.git":                  "adc://github.com/ako/roosterv2",
		"https://github.com/ako/roosterv2":                  "adc://github.com/ako/roosterv2",
		"https://user:pw@gitlab.example.org/team/app.git":   "adc://gitlab.example.org/team/app",
		"http://local_proxy@127.0.0.1:43123/git/ako/mxadec": "adc://github.com/ako/mxadec",
		"ssh://git@github.com/ako/roosterv2.git":            "adc://github.com/ako/roosterv2",
	}
	for in, want := range cases {
		if got := SourceFromRemote(in); got != want {
			t.Errorf("%s: got %s want %s", in, got, want)
		}
	}
}

func TestUnknownCommand(t *testing.T) {
	if code, _, _ := run(t, t.TempDir(), "", "frobnicate"); code != 2 {
		t.Fatal(code)
	}
}
