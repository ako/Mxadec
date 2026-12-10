package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func write(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	p := filepath.Join(dir, FileName)
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

const sample = `
[project]
source = "adc://github.com/ako/roosterv2"

[outbox]
path = ".adc/outbox"
retain_days = 30

[[sink]]
name = "repo-log"
kind = "file"
path = "facts/events.jsonl"
format = "data-only"

[[sink]]
name = "lake"
kind = "http"
url = "https://events.example.org/v1/events"
batch = 100
auth = "env:ADC_HTTP_TOKEN"

[[sink]]
name = "kafka"
kind = "kafka"
brokers = ["broker-1:9092"]
topic = "adc.events"
key = "source"
enabled = false
`

func TestLoadProposalExample(t *testing.T) {
	p := write(t, sample)
	c, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Sinks) != 3 || c.Project.Classification != "internal" {
		t.Fatalf("%+v", c)
	}
	t.Setenv("ADC_SINKS", "")
	act, err := c.ActiveSinks()
	if err != nil || len(act) != 2 {
		t.Fatalf("active %v %v", act, err)
	}
	t.Setenv("ADC_SINKS", "kafka")
	act, _ = c.ActiveSinks()
	if len(act) != 1 || act[0].Name != "kafka" {
		t.Fatal("ADC_SINKS override")
	}
	if c.StateDir() != filepath.Join(c.Root, ".adc", "state") {
		t.Fatal(c.StateDir())
	}
}

func TestFindWalksUp(t *testing.T) {
	p := write(t, sample)
	sub := filepath.Join(filepath.Dir(p), "a", "b")
	os.MkdirAll(sub, 0o755)
	got, err := Find(sub)
	if err != nil || got != p {
		t.Fatalf("%s %v", got, err)
	}
}

func TestRejectsInlineSecret(t *testing.T) {
	p := write(t, strings.Replace(sample, `auth = "env:ADC_HTTP_TOKEN"`, `auth = "sk-ant-abcdefghijklmnopqrstuvwxyz0123"`, 1))
	_, err := Load(p)
	if err == nil || !strings.Contains(err.Error(), "secret") {
		t.Fatalf("expected secret error, got %v", err)
	}
}

func TestRejectsUnknownKeys(t *testing.T) {
	p := write(t, sample+"\n[extra]\nfoo = 1\n")
	if _, err := Load(p); err == nil {
		t.Fatal("unknown key accepted")
	}
}

func TestAllows(t *testing.T) {
	if !Allows("internal", "public") || Allows("internal", "confidential") || !Allows("confidential", "confidential") {
		t.Fatal("Allows")
	}
}
