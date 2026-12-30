// Package config loads .adc.toml, the per-repository collector settings.
package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"

	"github.com/BurntSushi/toml"

	"github.com/ako/mxadec/internal/gitinfo"
	"github.com/ako/mxadec/internal/ids"
	"github.com/ako/mxadec/redact"
)

var viewRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)

// FileName is the configuration file looked up from the working directory upwards.
const FileName = ".adc.toml"

// ErrNotFound means no .adc.toml exists; emitting is then a no-op.
var ErrNotFound = errors.New("no " + FileName + " found")

// Classification levels, lowest first.
var levels = map[string]int{"public": 0, "internal": 1, "confidential": 2}

// Config is the parsed .adc.toml.
type Config struct {
	Project Project `toml:"project"`
	Outbox  Outbox  `toml:"outbox"`
	Redact  Redact  `toml:"redact"`
	Sinks   []Sink  `toml:"sink"`

	// Root is the directory holding .adc.toml; relative paths resolve against it.
	Root string `toml:"-"`
	// File is the path of the loaded file; empty when the config comes
	// from the user config alone.
	File string `toml:"-"`
	// UserFile is the user config merged in, if any.
	UserFile string `toml:"-"`

	outboxDir  string
	shared     bool
	worktreeID string
}

// Project identifies the event source.
type Project struct {
	Source         string `toml:"source"`
	Classification string `toml:"classification"`
	// Enabled = false turns adc off for the repository, user config included.
	Enabled *bool `toml:"enabled"`
	// UserSinks = false keeps the user config's sinks out of the repository.
	UserSinks *bool `toml:"user_sinks"`
}

// Outbox configures local storage.
type Outbox struct {
	// Path is the outbox directory, relative to the config root. Leave it
	// unset to share one outbox between all worktrees of a git clone, in
	// <git common dir>/adc/outbox (or .adc/outbox outside git).
	Path            string `toml:"path"`
	RetainDays      int    `toml:"retain_days"`
	SegmentMaxBytes int64  `toml:"segment_max_bytes"`
}

// Redact configures the emit-time redaction.
type Redact struct {
	Fields []string `toml:"fields"` // added to redact.DefaultFields
	Scan   *bool    `toml:"scan"`   // secret and email scanner, default on
}

// Sink is one delivery target.
type Sink struct {
	Name    string `toml:"name"`
	Kind    string `toml:"kind"` // file, http, kafka
	Enabled *bool  `toml:"enabled"`
	// Types limits the sink to matching event types, e.g. ["fact.*"].
	Types []string `toml:"types"`
	// MaxClassification is the highest project classification the sink accepts.
	MaxClassification string `toml:"max_classification"`

	// file
	Path   string `toml:"path"`
	Format string `toml:"format"` // envelope (default) or data-only
	// Scope is "worktree" (default): the sink takes only events emitted in
	// the worktree that ships it, with its own offset per worktree, so a
	// tracked log follows its branch. "all" takes every event in the outbox.
	Scope string `toml:"scope"`

	// http
	URL       string `toml:"url"`
	Batch     int    `toml:"batch"`
	Auth      string `toml:"auth"`       // env:VAR holding a bearer token
	HMAC      string `toml:"hmac"`       // env:VAR holding the signing key
	TimeoutS  int    `toml:"timeout_s"`  // request timeout, default 30
	AllowHTTP bool   `toml:"allow_http"` // permit plain http (loopback is always allowed)

	// Content is "full" or "metadata": with metadata, the prompt and tool
	// text under data.content of session events is left out. Default full
	// for file sinks, metadata for http and kafka. Facts are always whole.
	Content string `toml:"content"`

	// Sync makes "adc fact sync" read the project's fact history back from
	// this sink, so fact ids continue after every clone's: "duckgraphlake"
	// (SQL over the trace.fact_log view) or "adc" (GET on the sink's URL,
	// as adc receive serves it).
	Sync     string `toml:"sync"`
	SyncURL  string `toml:"sync_url"`  // default: the lake's /api/sql, or the sink's url
	SyncAuth string `toml:"sync_auth"` // default: auth
	SyncView string `toml:"sync_view"` // duckgraphlake: default trace.fact_log

	// FromUser marks a sink defined in the user config.
	FromUser bool `toml:"-"`

	// kafka; Key also applies to http ("source": sent as ?key=)
	Brokers []string `toml:"brokers"`
	Topic   string   `toml:"topic"`
	Key     string   `toml:"key"`
}

// IsEnabled reports whether the sink is on (the default).
func (s *Sink) IsEnabled() bool { return s.Enabled == nil || *s.Enabled }

// Find looks for .adc.toml in dir and its parents.
func Find(dir string) (string, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	for {
		p := filepath.Join(dir, FileName)
		if _, err := os.Stat(p); err == nil {
			return p, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", ErrNotFound
		}
		dir = parent
	}
}

// Load reads and checks a config file, applying defaults.
func Load(path string) (*Config, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	c := &Config{}
	md, err := toml.DecodeFile(abs, c)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if un := md.Undecoded(); len(un) > 0 {
		keys := make([]string, len(un))
		for i, k := range un {
			keys[i] = k.String()
		}
		return nil, fmt.Errorf("%s: unknown keys: %s", path, strings.Join(keys, ", "))
	}
	c.File = abs
	c.Root = filepath.Dir(abs)
	c.applyDefaults()
	if err := c.Check(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

// Discover finds and loads the config for dir, or the explicit path if given.
//
// Without an explicit file it merges in the user config (see UserFile):
// a repository with .adc.toml also gets the user's sinks, and one without
// gets a config built from the user config alone. It returns ErrNotFound
// when there is neither, and ErrOptedOut when .adc.toml sets
// project.enabled = false.
func Discover(dir, explicit string) (*Config, error) {
	if explicit != "" {
		return Load(explicit)
	}
	u, err := loadUser()
	if err != nil {
		return nil, err
	}
	p, err := Find(dir)
	if errors.Is(err, ErrNotFound) && u != nil {
		return forDir(dir, u)
	}
	if err != nil {
		return nil, err
	}
	c, err := Load(p)
	if err != nil {
		return nil, err
	}
	if c.Project.Enabled != nil && !*c.Project.Enabled {
		return nil, ErrOptedOut
	}
	if u != nil && c.UserSinks() {
		c.mergeUser(u)
		c.applyDefaults()
		if err := c.Check(); err != nil {
			return nil, fmt.Errorf("%s with %s: %w", p, c.UserFile, err)
		}
	}
	return c, nil
}

func (c *Config) applyDefaults() {
	if c.Project.Classification == "" {
		c.Project.Classification = "internal"
	}
	if c.Outbox.RetainDays == 0 {
		c.Outbox.RetainDays = 30
	}
	if c.Outbox.SegmentMaxBytes == 0 {
		c.Outbox.SegmentMaxBytes = 8 << 20
	}
	for i := range c.Sinks {
		s := &c.Sinks[i]
		switch s.Kind {
		case "file":
			if s.Content == "" {
				s.Content = "full"
			}
			if s.Format == "" {
				s.Format = "envelope"
			}
			if s.Scope == "" {
				s.Scope = "worktree"
			}
			if s.MaxClassification == "" {
				s.MaxClassification = "confidential" // stays on this machine
			}
		case "http":
			if s.Batch == 0 {
				s.Batch = 100
			}
			if s.TimeoutS == 0 {
				s.TimeoutS = 30
			}
			if s.Sync == "duckgraphlake" && s.SyncView == "" {
				s.SyncView = "trace.fact_log"
			}
		case "kafka":
			if s.Key == "" {
				s.Key = "source"
			}
		}
		if s.MaxClassification == "" {
			s.MaxClassification = "internal"
		}
		if s.Content == "" {
			s.Content = "metadata"
		}
	}
}

// Check validates the config, including that it holds no inline secrets.
func (c *Config) Check() error {
	var errs []error
	add := func(f string, a ...any) { errs = append(errs, fmt.Errorf(f, a...)) }
	if c.Project.Source == "" {
		add("project.source is required")
	} else if !strings.Contains(c.Project.Source, "://") {
		add("project.source %q must be a URI such as adc://github.com/owner/repo", c.Project.Source)
	}
	if _, ok := levels[c.Project.Classification]; !ok {
		add("project.classification %q must be public, internal or confidential", c.Project.Classification)
	}
	if c.Outbox.RetainDays < 0 {
		add("outbox.retain_days must be positive")
	}
	seen := map[string]bool{}
	for i, s := range c.Sinks {
		where := fmt.Sprintf("sink[%d]", i)
		if s.Name == "" {
			add("%s: name is required", where)
		} else {
			where = fmt.Sprintf("sink %q", s.Name)
			if seen[s.Name] {
				add("%s: duplicate name", where)
			}
			seen[s.Name] = true
			if strings.ContainsAny(s.Name, `/\ `) {
				add("%s: name must not contain slashes or spaces", where)
			}
		}
		if s.Kind != "http" && (s.Sync != "" || s.SyncURL != "" || s.SyncAuth != "" || s.SyncView != "") {
			add("%s: sync settings apply to http sinks only", where)
		}
		if s.Content != "full" && s.Content != "metadata" {
			add("%s: content %q must be full or metadata", where, s.Content)
		}
		if _, ok := levels[s.MaxClassification]; !ok {
			add("%s: max_classification %q must be public, internal or confidential", where, s.MaxClassification)
		}
		switch s.Kind {
		case "file":
			if s.Path == "" {
				add("%s: path is required", where)
			}
			if s.Format != "envelope" && s.Format != "data-only" {
				add("%s: format %q must be envelope or data-only", where, s.Format)
			}
			if s.Scope != "" && s.Scope != "worktree" && s.Scope != "all" {
				add("%s: scope %q must be worktree or all", where, s.Scope)
			}
		case "http":
			if s.URL == "" {
				add("%s: url is required", where)
			}
			if s.Key != "" && s.Key != "source" {
				add("%s: key %q must be source (sent as ?key=, e.g. for duckgraphlake's /events endpoint) or unset", where, s.Key)
			}
			if s.Sync != "" && s.Sync != "duckgraphlake" && s.Sync != "adc" {
				add("%s: sync %q must be duckgraphlake or adc", where, s.Sync)
			}
			if s.SyncView != "" && !viewRe.MatchString(s.SyncView) {
				add("%s: sync_view %q must be a [schema.]name", where, s.SyncView)
			}
			for k, v := range map[string]string{"auth": s.Auth, "hmac": s.HMAC, "sync_auth": s.SyncAuth} {
				if v != "" && !ValidSecretRef(v) {
					add("%s: %s must reference the secret as env:NAME or file:PATH, never hold it itself", where, k)
				}
			}
		case "kafka":
			if len(s.Brokers) == 0 || s.Topic == "" {
				add("%s: brokers and topic are required", where)
			}
			if s.Key != "source" && s.Key != "subject" && s.Key != "id" {
				add("%s: key %q must be source, subject or id", where, s.Key)
			}
		default:
			add("%s: kind %q must be file, http or kafka", where, s.Kind)
		}
	}
	if secret := findSecret(reflect.ValueOf(c).Elem(), ""); secret != "" {
		add("%s appears to contain a secret; put it in an environment variable and reference it as env:NAME", secret)
	}
	return errors.Join(errs...)
}

// findSecret walks string fields looking for anything the secret scanner flags.
func findSecret(v reflect.Value, path string) string {
	switch v.Kind() {
	case reflect.String:
		if redact.ContainsSecret(v.String()) {
			return path
		}
	case reflect.Struct:
		t := v.Type()
		for i := 0; i < v.NumField(); i++ {
			tag := t.Field(i).Tag.Get("toml")
			if tag == "-" || !t.Field(i).IsExported() {
				continue
			}
			if p := findSecret(v.Field(i), strings.TrimPrefix(path+"."+tag, ".")); p != "" {
				return p
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			if p := findSecret(v.Index(i), fmt.Sprintf("%s[%d]", path, i)); p != "" {
				return p
			}
		}
	case reflect.Pointer:
		if !v.IsNil() {
			return findSecret(v.Elem(), path)
		}
	}
	return ""
}

// Abs resolves a path relative to the config root.
func (c *Config) Abs(p string) string {
	if rest, ok := strings.CutPrefix(p, "~/"); ok {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, rest)
		}
	}
	if filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(c.Root, p)
}

// OutboxDir is the absolute outbox directory. With no outbox.path it is
// <git common dir>/adc/outbox, shared by every worktree of the clone, or
// .adc/outbox when the root is not in a git repository.
func (c *Config) OutboxDir() string {
	if c.outboxDir == "" {
		switch {
		case c.Outbox.Path != "":
			c.outboxDir = c.Abs(c.Outbox.Path)
		case gitinfo.CommonDir(c.Root) != "":
			c.outboxDir = filepath.Join(gitinfo.CommonDir(c.Root), "adc", "outbox")
			c.shared = true
		default:
			c.outboxDir = c.Abs(filepath.Join(".adc", "outbox"))
		}
	}
	return c.outboxDir
}

// SharedOutbox reports whether the outbox lives in the git common
// directory, shared by all worktrees of the clone.
func (c *Config) SharedOutbox() bool {
	c.OutboxDir()
	return c.shared
}

// WorktreeID is a random id naming this worktree, created on first use
// and kept in the worktree's own git directory (or .adc/ outside git).
// It tells apart events from parallel agents sharing one outbox.
func (c *Config) WorktreeID() (string, error) {
	if c.worktreeID != "" {
		return c.worktreeID, nil
	}
	dir := gitinfo.GitDir(c.Root)
	if dir == "" {
		dir = filepath.Dir(c.OutboxDir())
	}
	p := filepath.Join(dir, "adc-worktree-id")
	id, err := ids.ReadOrCreate(p)
	if err != nil {
		return "", fmt.Errorf("worktree id: %w", err)
	}
	c.worktreeID = id
	return id, nil
}

// WorktreeScoped reports whether a sink keeps a separate offset per
// worktree and takes only that worktree's events.
func (s *Sink) WorktreeScoped() bool { return s.Kind == "file" && s.Scope != "all" }

// StateDir holds per-sink offsets, next to the outbox.
func (c *Config) StateDir() string { return filepath.Join(filepath.Dir(c.OutboxDir()), "state") }

// DeadDir holds events sinks rejected for good.
func (c *Config) DeadDir() string { return filepath.Join(filepath.Dir(c.OutboxDir()), "dead") }

// ScanEnabled reports whether the secret scanner runs at emit time.
func (c *Config) ScanEnabled() bool { return c.Redact.Scan == nil || *c.Redact.Scan }

// RedactFields returns the default deny-list plus configured fields.
func (c *Config) RedactFields() []string {
	return append(append([]string{}, redact.DefaultFields...), c.Redact.Fields...)
}

// Sink returns the named sink.
func (c *Config) Sink(name string) (*Sink, bool) {
	for i := range c.Sinks {
		if c.Sinks[i].Name == name {
			return &c.Sinks[i], true
		}
	}
	return nil, false
}

// ActiveSinks returns the sinks to ship to: those enabled in the file,
// narrowed by ADC_SINKS (a comma-separated list) when it is set. A sink
// named in ADC_SINKS ships even if the file disables it.
func (c *Config) ActiveSinks() ([]*Sink, error) {
	var out []*Sink
	if env := strings.TrimSpace(os.Getenv("ADC_SINKS")); env != "" {
		for _, n := range strings.Split(env, ",") {
			n = strings.TrimSpace(n)
			if n == "" {
				continue
			}
			s, ok := c.Sink(n)
			if !ok {
				return nil, fmt.Errorf("ADC_SINKS names unknown sink %q", n)
			}
			out = append(out, s)
		}
		return out, nil
	}
	for i := range c.Sinks {
		if c.Sinks[i].IsEnabled() {
			out = append(out, &c.Sinks[i])
		}
	}
	return out, nil
}

// Allows reports whether a sink with limit max accepts events of class cls.
func Allows(max, cls string) bool {
	if cls == "" {
		cls = "internal"
	}
	m, ok1 := levels[max]
	c, ok2 := levels[cls]
	return ok1 && ok2 && c <= m
}

// Disabled reports whether ADC_DISABLED turns emitting off.
func Disabled() bool {
	v := strings.TrimSpace(os.Getenv("ADC_DISABLED"))
	return v != "" && v != "0" && !strings.EqualFold(v, "false")
}

// Template is the .adc.toml written by adc init.
const Template = `# adc: agentic development event collector. Commit this file; never put
# secrets in it (reference them as env:NAME).

[project]
source = %q
classification = "internal"   # public, internal or confidential

[outbox]
# path = ".adc/outbox"        # default: <git common dir>/adc/outbox, shared by all worktrees
retain_days = 30              # shipped segments kept this long

[[sink]]
name = "repo-log"
kind = "file"
path = ".adc/events.jsonl"
format = "envelope"           # or "data-only" to write the payload alone

# [[sink]]
# name = "lake"
# kind = "http"
# url = "https://events.example.org/v1/events"
# batch = 100
# auth = "env:ADC_HTTP_TOKEN"
# hmac = "env:ADC_HMAC_KEY"
`
