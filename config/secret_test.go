package config

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestResolveSecret(t *testing.T) {
	t.Setenv("ADC_T_TOKEN", "abc")
	if v, err := ResolveSecret("env:ADC_T_TOKEN"); err != nil || v != "abc" {
		t.Fatal(v, err)
	}
	p := filepath.Join(t.TempDir(), "tok")
	os.WriteFile(p, []byte(" xyz\n"), 0o600)
	if v, err := ResolveSecret("file:" + p); err != nil || v != "xyz" {
		t.Fatal(v, err)
	}
	if runtime.GOOS != "windows" {
		os.Chmod(p, 0o644)
		if _, err := ResolveSecret("file:" + p); err == nil || !strings.Contains(err.Error(), "chmod 600") {
			t.Fatal("world-readable token accepted")
		}
	}
	if ValidSecretRef("sk-live-1234") || !ValidSecretRef("file:~/t") || ValidSecretRef("env:") {
		t.Fatal("ValidSecretRef")
	}
}

func TestUserConfig(t *testing.T) {
	home := t.TempDir()
	u := filepath.Join(home, "config.toml")
	t.Setenv("ADC_USER_CONFIG", u)
	t.Setenv("XDG_STATE_HOME", filepath.Join(home, "state"))
	os.WriteFile(u, []byte(`
[[sink]]
name = "lake"
kind = "http"
url = "https://lake.example.com/events/adc"
auth = "file:~/.config/adc/lake-token"
`), 0o644)

	// A directory outside git gets an outbox under the state directory.
	plain := t.TempDir()
	c, err := Discover(plain, "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(c.OutboxDir(), filepath.Join(home, "state")) || !strings.HasPrefix(c.Project.Source, "adc://local/") {
		t.Fatalf("outbox %s source %s", c.OutboxDir(), c.Project.Source)
	}
	if s, _ := c.Sink("lake"); s == nil || s.Content != "metadata" || !s.FromUser {
		t.Fatalf("lake sink: %+v", s)
	}

	// A repository config gets the user's sinks; its own win on name.
	repo := t.TempDir()
	os.WriteFile(filepath.Join(repo, FileName), []byte(`
[project]
source = "adc://github.com/acme/billing"
[[sink]]
name = "log"
kind = "file"
path = "events.jsonl"
`), 0o644)
	c, err = Discover(repo, "")
	if err != nil || len(c.Sinks) != 2 || c.Sinks[0].Content != "full" {
		t.Fatalf("%v %+v", err, c)
	}
	os.WriteFile(filepath.Join(repo, FileName), []byte("[project]\nsource = \"adc://github.com/acme/billing\"\nuser_sinks = false\n"), 0o644)
	if c, _ = Discover(repo, ""); len(c.Sinks) != 0 {
		t.Fatalf("user_sinks = false still merged: %+v", c.Sinks)
	}
	os.WriteFile(filepath.Join(repo, FileName), []byte("[project]\nsource = \"adc://github.com/acme/billing\"\nenabled = false\n"), 0o644)
	if _, err = Discover(repo, ""); err != ErrOptedOut {
		t.Fatal(err)
	}

	// The user config names no project and holds no secret.
	os.WriteFile(u, []byte("[project]\nsource = \"adc://x/y\"\n"), 0o644)
	if _, err = Discover(plain, ""); err == nil {
		t.Fatal("project.source accepted in the user config")
	}
	os.WriteFile(u, []byte("[[sink]]\nname = \"lake\"\nkind = \"http\"\nurl = \"https://l\"\nauth = \"Bearer abc\"\n"), 0o644)
	if _, err = Discover(plain, ""); err == nil {
		t.Fatal("inline secret accepted")
	}
}

func TestSyncSettings(t *testing.T) {
	dir := t.TempDir()
	load := func(sink string) (*Config, error) {
		p := filepath.Join(dir, FileName)
		os.WriteFile(p, []byte("[project]\nsource = \"adc://github.com/acme/billing\"\n[[sink]]\nname = \"lake\"\n"+sink), 0o644)
		return Load(p)
	}
	c, err := load("kind = \"http\"\nurl = \"https://l/events/adc\"\nsync = \"duckgraphlake\"\nsync_auth = \"file:~/t\"\n")
	if err != nil || c.Sinks[0].SyncView != "trace.fact_log" {
		t.Fatalf("%v %+v", err, c)
	}
	for _, bad := range []string{
		"kind = \"file\"\npath = \"x\"\nsync = \"adc\"\n",
		"kind = \"http\"\nurl = \"https://l\"\nsync = \"kafka\"\n",
		"kind = \"http\"\nurl = \"https://l\"\nsync = \"duckgraphlake\"\nsync_view = \"x; drop table y\"\n",
		"kind = \"http\"\nurl = \"https://l\"\nsync = \"adc\"\nsync_auth = \"plain-token-value\"\n",
	} {
		if _, err := load(bad); err == nil {
			t.Fatalf("accepted:\n%s", bad)
		}
	}
}
