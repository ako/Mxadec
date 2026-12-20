package cli

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ako/mxadec/event"
	"github.com/ako/mxadec/receiver"
)

// TestClaudeCodeToLake: with a user config and the Claude Code hooks
// installed, a session in a repository with no .adc.toml reaches the
// lake: session events without prompt text, facts whole, the source
// taken from the git remote.
func TestClaudeCodeToLake(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
	for _, k := range []string{"ADC_DISABLED", "ADC_SINKS", "ADC_CONFIG", "ADC_SESSION", "CLAUDE_CODE_SESSION_ID"} {
		t.Setenv(k, "")
	}
	lake := filepath.Join(t.TempDir(), "lake.jsonl")
	rcv, _ := receiver.New(lake)
	srv := httptest.NewServer(rcv)
	defer srv.Close()

	home := t.TempDir()
	t.Setenv("CLAUDE_CONFIG_DIR", filepath.Join(home, ".claude"))
	userCfg := filepath.Join(home, ".config", "adc", "config.toml")
	t.Setenv("ADC_USER_CONFIG", userCfg)
	repo := filepath.Join(t.TempDir(), "billing")
	os.MkdirAll(repo, 0o755)
	git(t, repo, "init", "-q", "-b", "main")
	git(t, repo, "remote", "add", "origin", "git@github.com:Acme/Billing.git")

	mustRun(t, repo, "", "init", "--user", "--lake", srv.URL+"/events/adc")
	tok := filepath.Join(filepath.Dir(userCfg), "lake-token")
	os.WriteFile(tok, []byte("t0ken\n"), 0o600)

	// Install twice: the second run changes nothing.
	out := mustRun(t, repo, "", "install", "claude-code")
	if !strings.Contains(out, "SessionStart, UserPromptSubmit, Stop, SubagentStop, SessionEnd") {
		t.Fatalf("install: %s", out)
	}
	if out := mustRun(t, repo, "", "install", "claude-code"); !strings.Contains(out, "hooks already in") {
		t.Fatalf("second install: %s", out)
	}
	settings := filepath.Join(home, ".claude", "settings.json")
	raw, _ := os.ReadFile(settings)
	if strings.Count(string(raw), "hook claude-code") != 5 {
		t.Fatalf("settings: %s", raw)
	}
	if b, err := os.ReadFile(filepath.Join(home, ".claude", "skills", "adc-facts", "SKILL.md")); err != nil {
		t.Fatal(err)
	} else if strings.Contains(string(b), "\r") {
		t.Fatal("skill written with CRLF line endings")
	}

	hook := func(ev string, extra map[string]any) {
		m := map[string]any{"session_id": "cc-42", "cwd": repo, "hook_event_name": ev, "transcript_path": "/secret/path.jsonl"}
		for k, v := range extra {
			m[k] = v
		}
		b, _ := json.Marshal(m)
		code, out, e := run(t, t.TempDir(), string(b), "hook", "claude-code")
		if code != 0 || out != "" || e != "" {
			t.Fatalf("hook %s: %d %q %q", ev, code, out, e)
		}
	}
	hook("SessionStart", map[string]any{"source": "startup"})
	hook("UserPromptSubmit", map[string]any{"prompt": "Clerks must be able to cancel invoices"})
	// The agent records its reading, as the skill teaches.
	mustRun(t, repo, "", "fact", "add", "source", "Prompt: cancel invoices", "--session", "cc-42")
	mustRun(t, repo, "", "fact", "add", "requirement", "A clerk can void an issued invoice", "-l", "derived_from:SRC-001",
		"-b", "Read as: void keeps the invoice", "--session", "cc-42")
	hook("Stop", nil)
	hook("SessionEnd", map[string]any{"reason": "exit"})
	hook("PreToolUse", map[string]any{"tool_name": "Bash"}) // not recorded
	if code, _, e := run(t, repo, "not json", "hook", "claude-code"); code != 0 || !strings.Contains(e, "not JSON") {
		t.Fatalf("bad hook input must not fail the agent: %d %q", code, e)
	}

	mustRun(t, repo, "", "ship", "--once")
	f, err := os.ReadFile(lake)
	if err != nil {
		t.Fatal(err)
	}
	var types []string
	for _, line := range strings.Split(strings.TrimSpace(string(f)), "\n") {
		var e event.Event
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatal(err)
		}
		types = append(types, event.ShortType(e.Type))
		if e.Source != "adc://github.com/acme/billing" || e.Session != "cc-42" {
			t.Fatalf("provenance: %s %s", e.Source, e.Session)
		}
		d := string(e.Data)
		if strings.Contains(d, "cancel invoices\"}") || strings.Contains(d, "/secret/path") {
			t.Fatalf("content reached the lake: %s", d)
		}
		if e.Type == "session.prompted" || strings.HasSuffix(e.Type, "session.prompted") {
			if !strings.Contains(d, `"content_omitted":true`) || !strings.Contains(d, `"prompt_chars":38`) {
				t.Fatalf("prompted: %s", d)
			}
		}
		if strings.HasSuffix(e.Type, "fact.added") && strings.HasPrefix(e.Subject, "REQ") && !strings.Contains(d, "void keeps") {
			t.Fatalf("fact stripped: %s", d)
		}
	}
	want := "session.started session.prompted fact.added fact.added session.turn_ended session.ended"
	if got := strings.Join(types, " "); got != want {
		t.Fatalf("lake got %s\nwant %s", got, want)
	}

	// The full prompt stays in the local outbox.
	out = mustRun(t, repo, "", "tail", "--follow=false", "--type", "session.prompted")
	if !strings.Contains(out, "cancel invoices") {
		t.Fatalf("outbox lacks the prompt: %s", out)
	}

	// A repository can opt out.
	os.WriteFile(filepath.Join(repo, ".adc.toml"), []byte("[project]\nsource = \"adc://x/y\"\nenabled = false\n"), 0o644)
	hook("SessionStart", map[string]any{"source": "resume"})
	if code, _, _ := run(t, repo, "", "fact", "add", "requirement", "x"); code == 0 {
		t.Fatal("fact recorded in an opted-out repository")
	}

	out = mustRun(t, repo, "", "uninstall", "claude-code")
	raw, _ = os.ReadFile(settings)
	if strings.Contains(string(raw), "hook claude-code") || !strings.Contains(out, "remove") {
		t.Fatalf("uninstall left: %s\n%s", raw, out)
	}
}

func TestInstallKeepsOtherHooks(t *testing.T) {
	dir := filepath.Join(t.TempDir(), ".claude")
	t.Setenv("CLAUDE_CONFIG_DIR", dir)
	os.MkdirAll(dir, 0o755)
	orig := `{"model": "opus", "hooks": {"Stop": [{"hooks": [{"type": "command", "command": "say done"}]}]}}`
	os.WriteFile(filepath.Join(dir, "settings.json"), []byte(orig), 0o600)
	mustRun(t, t.TempDir(), "", "install", "claude-code")
	mustRun(t, t.TempDir(), "", "uninstall", "claude-code")
	var got, want map[string]any
	raw, _ := os.ReadFile(filepath.Join(dir, "settings.json"))
	json.Unmarshal(raw, &got)
	json.Unmarshal([]byte(orig), &want)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("settings changed:\n%s", raw)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "settings.json.adc-backup")); string(b) != orig {
		t.Fatal("no backup of the original settings")
	}
	os.WriteFile(filepath.Join(dir, "settings.json"), []byte("{oops"), 0o600)
	if code, _, e := run(t, t.TempDir(), "", "install", "claude-code"); code == 0 || !strings.Contains(e, "leaves it alone") {
		t.Fatalf("broken settings overwritten: %q", e)
	}
}

// TestSkillExampleWorks runs the batch in the skill, so the example
// agents copy stays valid.
func TestSkillExampleWorks(t *testing.T) {
	dir := factRepo(t)
	s := strings.ReplaceAll(claudeSkill, "\r\n", "\n")
	i := strings.Index(s, "adc fact batch - <<'JSON'\n")
	if i < 0 {
		t.Fatal("no batch example in the skill")
	}
	j := strings.Index(s[i:], "\nJSON\n")
	if j < 0 {
		t.Fatal("batch example in the skill is not closed")
	}
	batch := s[i+len("adc fact batch - <<'JSON'\n") : i+j]
	out := mustRun(t, dir, batch, "fact", "batch", "-")
	if strings.Count(out, "\n") != 6 {
		t.Fatalf("batch: %s", out)
	}
	for _, cmd := range []string{
		"fact add component Invoicing -a src/invoicing/ -l implements:REQ-001 -l implements:RUL-001",
		"fact set CMP-001 -s built",
		"fact add test Voiding -l verifies:REQ-001",
		"fact set TST-001 -s passing",
		"fact set REQ-001 -s verified",
	} {
		mustRun(t, dir, "", strings.Fields(cmd)...)
	}
}
