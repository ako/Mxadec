package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/ako/mxadec/adc"
)

func cmdEmit(env Env, args []string) error {
	fs, cfgPath := flags(env, "emit", "emit <type> [--subject ID] [--data JSON|@file|@-] [flags]")
	subject := fs.String("subject", "", "local id of the fact or thing the event is about, e.g. SLC-005")
	data := fs.String("data", "", "payload: inline JSON, @file, or @- for stdin")
	at := fs.String("time", "", "when the change happened (RFC 3339); default now")
	schema := fs.String("dataschema", "", "schema URI of data; default adc://schema/<family>/1")
	session := fs.String("session", "", "agent session id; default ADC_SESSION or the Claude Code session")
	actor := fs.String("actor", "", "who made the change: agent or human:<id>")
	commit := fs.String("commit", "", "git commit the change rests on; default HEAD")
	tool := fs.String("tool", "", "producer and version, e.g. facts.py/2.1")
	print := fs.Bool("print", false, "print the whole event instead of its id")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		fs.Usage()
		return errUsage
	}

	c, err := adc.Open(env.Dir, *cfgPath)
	if err != nil {
		return err
	}
	if c.Disabled() {
		return nil // no .adc.toml or ADC_DISABLED: emitting is a no-op
	}
	payload, err := readData(env, *data)
	if err != nil {
		return err
	}
	o := adc.Options{Subject: *subject, DataSchema: *schema, Session: *session, Actor: *actor, Commit: *commit, Tool: *tool}
	if *at != "" {
		t, err := time.Parse(time.RFC3339Nano, *at)
		if err != nil {
			return fmt.Errorf("--time: %w", err)
		}
		o.Time = t
	}
	e, err := c.Emit(pos[0], payload, o)
	if err != nil {
		return err
	}
	if *print {
		b, _ := e.MarshalJSON()
		fmt.Fprintln(env.Stdout, string(b))
	} else {
		fmt.Fprintln(env.Stdout, e.ID)
	}
	if e.Redacted {
		fmt.Fprintln(env.Stderr, "adc emit: personal data or a secret was masked in this event")
	}
	return nil
}

func readData(env Env, v string) (json.RawMessage, error) {
	if v == "" {
		return nil, nil
	}
	var b []byte
	var err error
	switch {
	case v == "@-":
		b, err = io.ReadAll(env.Stdin)
	case strings.HasPrefix(v, "@"):
		b, err = os.ReadFile(v[1:])
	default:
		b = []byte(v)
	}
	if err != nil {
		return nil, fmt.Errorf("--data: %w", err)
	}
	b = []byte(strings.TrimRight(string(b), "\r\n"))
	if !json.Valid(b) {
		return nil, errors.New("--data is not valid JSON")
	}
	return b, nil
}

func cmdImport(env Env, args []string) error {
	fs, cfgPath := flags(env, "import", "import <file|->")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		fs.Usage()
		return errUsage
	}
	c, err := openClient(env, *cfgPath)
	if err != nil {
		return err
	}
	res, err := c.Import(pos[0])
	if err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "read %d, added %d, already imported %d\n", res.Read, res.Added, res.Existing)
	for _, s := range res.Aligned {
		fmt.Fprintf(env.Stdout, "sink %q already holds these lines; its offset was moved past them\n", s)
	}
	for _, w := range res.Warnings {
		fmt.Fprintln(env.Stderr, "warning:", w)
	}
	return nil
}
