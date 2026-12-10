package redact

import (
	"encoding/json"
	"testing"
)

func TestUnchangedKeepsBytes(t *testing.T) {
	r := New(DefaultFields, true)
	in := json.RawMessage(`{"b": 1, "a": "plain text"}`)
	out, changed, err := r.JSON(in)
	if err != nil || changed || string(out) != string(in) {
		t.Fatalf("got %s %v %v", out, changed, err)
	}
}

func TestMasksFieldsAndSecrets(t *testing.T) {
	r := New(DefaultFields, true)
	in := json.RawMessage(`{"z":1,"Email":"x@y.org","note":"call me at jan@example.com","nested":[{"token":"abc"}],"k":"ghp_0123456789abcdefghijklmnopqrstuvwxyz"}`)
	out, changed, err := r.JSON(in)
	if err != nil || !changed {
		t.Fatalf("changed=%v err=%v", changed, err)
	}
	want := `{"z":1,"Email":"[REDACTED]","note":"call me at [REDACTED]","nested":[{"token":"[REDACTED]"}],"k":"[REDACTED]"}`
	if string(out) != want {
		t.Fatalf("\n got %s\nwant %s", out, want)
	}
}

func TestScanOff(t *testing.T) {
	r := New(nil, false)
	in := json.RawMessage(`{"note":"jan@example.com"}`)
	_, changed, _ := r.JSON(in)
	if changed {
		t.Fatal("scan disabled but changed")
	}
}

func TestContainsSecret(t *testing.T) {
	if !ContainsSecret("token = sk-ant-abcdefghijklmnopqrstuvwxyz") || ContainsSecret("env:ADC_HTTP_TOKEN") {
		t.Fatal("ContainsSecret")
	}
}
