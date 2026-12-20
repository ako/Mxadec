// Package cli implements the adc command line.
package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/ako/mxadec/adc"
	"github.com/ako/mxadec/config"
)

const usage = `adc records agentic development events in a local outbox and ships
them to files, HTTP endpoints or brokers.

Usage:
  adc <command> [arguments] [flags]

Write to the outbox:
  emit <type>       wrap a payload in an event and append it (never uses the network)
  import <file>     wrap an existing event log; re-running adds nothing
  fact <sub>        record requirements, rules, components, tests and their links
                    (add, batch, link, unlink, set, show, list, types)

Ship from the outbox:
  ship              send unshipped events to every sink (--once: one pass, no retries)
  daemon            ship continuously, watching the outbox
  replay            reset a sink's offset to resend history

Inspect:
  status            per sink: offset, events waiting, last error
  tail              print outbox events as they arrive
  validate [file]   check the config and events against the envelope rules

Agents:
  install claude-code   add the fact skill and session hooks to Claude Code (--project: this repo only)
  uninstall claude-code remove them
  hook claude-code      record a session event from a Claude Code hook (run by the hooks)

Other:
  init              write a starter .adc.toml (--user --lake URL: the user config, for every repo)
  receive           run the reference HTTP receiver (for tests and small lakes)
  version           print the version

Run 'adc <command> -h' for a command's flags.

Environment:
  ADC_SINKS=a,b     ship only these sinks
  ADC_DISABLED=1    make emit a no-op
  ADC_SESSION, ADC_ACTOR, ADC_COMMIT, ADC_TOOL   override detected provenance
  ADC_CONFIG        path to .adc.toml (default: searched upwards from the current directory)
  ADC_USER_CONFIG   path to the user config (default ~/.config/adc/config.toml)
`

// Env carries the process environment, so tests can substitute it.
type Env struct {
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	Dir    string
	Ctx    context.Context
}

// Run executes the command line and returns the exit code.
func Run(env Env, args []string) int {
	if env.Ctx == nil {
		env.Ctx = context.Background()
	}
	if env.Dir == "" {
		env.Dir, _ = os.Getwd()
	}
	if len(args) == 0 {
		fmt.Fprint(env.Stderr, usage)
		return 2
	}
	cmds := map[string]func(Env, []string) error{
		"emit":      cmdEmit,
		"fact":      cmdFact,
		"hook":      cmdHook,
		"install":   cmdInstall,
		"uninstall": cmdUninstall,
		"import":    cmdImport,
		"ship":      cmdShip,
		"daemon":    cmdDaemon,
		"replay":    cmdReplay,
		"status":    cmdStatus,
		"tail":      cmdTail,
		"validate":  cmdValidate,
		"init":      cmdInit,
		"receive":   cmdReceive,
		"version": func(e Env, _ []string) error {
			fmt.Fprintln(e.Stdout, "adc", adc.Version)
			return nil
		},
	}
	name := args[0]
	switch name {
	case "-h", "--help", "help":
		fmt.Fprint(env.Stdout, usage)
		return 0
	case "-v", "--version":
		name = "version"
	}
	fn, ok := cmds[name]
	if !ok {
		fmt.Fprintf(env.Stderr, "adc: unknown command %q\n\n%s", name, usage)
		return 2
	}
	err := fn(env, args[1:])
	switch {
	case err == nil:
		return 0
	case errors.Is(err, flag.ErrHelp):
		return 0
	case errors.Is(err, errUsage):
		return 2
	case errors.Is(err, errSilent):
		return 1
	}
	fmt.Fprintf(env.Stderr, "adc %s: %v\n", name, err)
	return 1
}

var (
	errUsage  = errors.New("usage")
	errSilent = errors.New("failed")
)

// newFlagSet creates a FlagSet whose usage prints the synopsis.
func newFlagSet(env Env, name, synopsis string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(env.Stderr)
	fs.Usage = func() {
		fmt.Fprintf(env.Stderr, "Usage: adc %s\n\nFlags:\n", synopsis)
		fs.PrintDefaults()
	}
	return fs
}

// flags creates a FlagSet with the shared --config flag.
func flags(env Env, name, synopsis string) (*flag.FlagSet, *string) {
	fs := newFlagSet(env, name, synopsis)
	cfg := fs.String("config", os.Getenv("ADC_CONFIG"), "path to .adc.toml")
	return fs, cfg
}

// parse parses flags that may appear before or after positional arguments.
func parse(fs *flag.FlagSet, args []string) ([]string, error) {
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil, err
			}
			return nil, errUsage
		}
		args = fs.Args()
		if len(args) == 0 {
			return pos, nil
		}
		pos = append(pos, args[0])
		args = args[1:]
	}
}

func loadConfig(env Env, explicit string) (*config.Config, error) {
	cfg, err := config.Discover(env.Dir, explicit)
	if errors.Is(err, config.ErrNotFound) {
		return nil, fmt.Errorf("%w in %s or its parents; run 'adc init' first", err, env.Dir)
	}
	return cfg, err
}

func openClient(env Env, explicit string) (*adc.Client, error) {
	cfg, err := loadConfig(env, explicit)
	if err != nil {
		return nil, err
	}
	return adc.FromConfig(cfg)
}

func stringsFlag(fs *flag.FlagSet, name, usage string) *[]string {
	var v multi
	fs.Var(&v, name, usage)
	return (*[]string)(&v)
}

type multi []string

func (m *multi) String() string     { return strings.Join(*m, ",") }
func (m *multi) Set(v string) error { *m = append(*m, v); return nil }

func newTab(w io.Writer) *tabwriter.Writer { return tabwriter.NewWriter(w, 0, 0, 2, ' ', 0) }

func ago(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	d := time.Since(t).Round(time.Second)
	if d < 0 {
		return "in " + (-d).String()
	}
	return d.String() + " ago"
}
