// Package adc is the producer-side library of the agentic development
// event collector. A producer calls Emit; the event is wrapped in a
// CloudEvents envelope, redacted, and appended to the local outbox. Emit
// never touches the network; shipping is a separate step (see package ship).
package adc

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/user"
	"strings"
	"time"

	"github.com/ako/mxadec/config"
	"github.com/ako/mxadec/event"
	"github.com/ako/mxadec/internal/gitinfo"
	"github.com/ako/mxadec/outbox"
	"github.com/ako/mxadec/redact"
)

var errDisabled = errors.New("adc is disabled: no .adc.toml or user config, or ADC_DISABLED is set")

// Version is the adc version, set at build time with -ldflags.
var Version = "0.1.0-dev"

// UserAgent identifies adc to HTTP receivers.
func UserAgent() string { return "adc/" + Version }

// Client emits events for one repository.
type Client struct {
	Cfg      *config.Config
	Outbox   *outbox.Outbox
	disabled bool
	redactor *redact.Redactor
	commit   *string // cached git commit
	branch   *string // cached git branch
}

// Open loads the config for dir (or the explicit file) and opens its
// outbox. When there is no .adc.toml, or ADC_DISABLED is set, it returns a
// disabled client whose Emit is a no-op.
func Open(dir, configFile string) (*Client, error) {
	if config.Disabled() {
		return &Client{disabled: true}, nil
	}
	cfg, err := config.Discover(dir, configFile)
	if errors.Is(err, config.ErrNotFound) || errors.Is(err, config.ErrOptedOut) {
		return &Client{disabled: true}, nil
	}
	if err != nil {
		return nil, err
	}
	return FromConfig(cfg)
}

// FromConfig opens the outbox for a loaded config.
func FromConfig(cfg *config.Config) (*Client, error) {
	ob, err := outbox.Open(cfg.OutboxDir(), cfg.Outbox.SegmentMaxBytes)
	if err != nil {
		return nil, err
	}
	return &Client{Cfg: cfg, Outbox: ob, redactor: redact.New(cfg.RedactFields(), cfg.ScanEnabled())}, nil
}

// Disabled reports whether Emit is a no-op.
func (c *Client) Disabled() bool { return c.disabled }

// Options are optional emit settings. Empty fields are detected.
type Options struct {
	Subject    string
	Time       time.Time // when the change happened; default now
	DataSchema string    // default adc://schema/<family>/1
	Session    string
	Actor      string
	Commit     string
	Branch     string
	Tool       string // producer and version, e.g. "facts.py/2.1"; adc's own version is appended
	ID         string // normally generated; set only to re-emit a known event
}

// Emit wraps data in an envelope and appends it to the outbox. data may be
// json.RawMessage or []byte (kept byte for byte), or any value, which is
// JSON-encoded. typ may be short ("fact.added") or qualified. It returns
// nil, nil when the client is disabled.
func (c *Client) Emit(typ string, data any, o Options) (*event.Event, error) {
	if c.disabled {
		return nil, nil
	}
	e, err := c.Build(typ, data, o)
	if err != nil {
		return nil, err
	}
	if err := c.Outbox.Append(e); err != nil {
		return nil, err
	}
	return e, nil
}

// Build creates the envelope Emit would append, without appending it.
func (c *Client) Build(typ string, data any, o Options) (*event.Event, error) {
	if c.disabled {
		return nil, errDisabled
	}
	if strings.TrimSpace(typ) == "" {
		return nil, errors.New("event type is required")
	}
	raw, err := toRaw(data)
	if err != nil {
		return nil, err
	}
	t := o.Time
	if t.IsZero() {
		t = time.Now()
	}
	t = t.Truncate(time.Millisecond) // the precision of the ULID's time part
	e := &event.Event{
		SpecVersion:    event.SpecVersion,
		ID:             o.ID,
		Source:         c.Cfg.Project.Source,
		Type:           event.QualifyType(typ),
		Subject:        o.Subject,
		Time:           t.UTC(),
		DataSchema:     o.DataSchema,
		Session:        firstNonEmpty(o.Session, DetectSession()),
		Actor:          firstNonEmpty(o.Actor, DetectActor()),
		Commit:         o.Commit,
		Tool:           toolString(o.Tool),
		Classification: c.Cfg.Project.Classification,
		Branch:         o.Branch,
		Data:           raw,
	}
	if e.Worktree, err = c.Cfg.WorktreeID(); err != nil {
		return nil, err
	}
	if e.Branch == "" {
		e.Branch = c.detectBranch()
	}
	if e.ID == "" {
		e.ID = event.NewULID(t).String()
	}
	if len(raw) > 0 {
		e.DataContentType = "application/json"
		if e.DataSchema == "" {
			e.DataSchema = event.DefaultDataSchema(e.Type)
		}
	}
	if e.Commit == "" {
		e.Commit = c.detectCommit()
	}
	if err := c.Redact(e); err != nil {
		return nil, err
	}
	if ps := event.Validate(e); event.HasErrors(ps) {
		return nil, fmt.Errorf("invalid event: %v", ps)
	}
	return e, nil
}

// Redact masks deny-listed fields and secrets in the event's data and
// subject, setting adcredacted when anything changed.
func (c *Client) Redact(e *event.Event) error {
	out, changed, err := c.redactor.JSON(e.Data)
	if err != nil {
		return fmt.Errorf("data: %w", err)
	}
	if changed {
		e.Data = out
		e.Redacted = true
	}
	if s, ok := c.redactor.Text(e.Subject); ok {
		e.Subject = s
		e.Redacted = true
	}
	return nil
}

func toRaw(data any) (json.RawMessage, error) {
	var raw []byte
	switch d := data.(type) {
	case nil:
		return nil, nil
	case json.RawMessage:
		raw = d
	case []byte:
		raw = d
	default:
		b, err := json.Marshal(d)
		if err != nil {
			return nil, fmt.Errorf("data: %w", err)
		}
		raw = b
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil, nil
	}
	if !json.Valid(raw) {
		return nil, errors.New("data is not valid JSON")
	}
	return raw, nil
}

func firstNonEmpty(ss ...string) string {
	for _, s := range ss {
		if s != "" {
			return s
		}
	}
	return ""
}

func toolString(producer string) string {
	producer = firstNonEmpty(producer, os.Getenv("ADC_TOOL"))
	if producer == "" {
		return UserAgent()
	}
	return producer + " " + UserAgent()
}

// DetectSession returns ADC_SESSION, or the Claude Code session id.
func DetectSession() string {
	return firstNonEmpty(os.Getenv("ADC_SESSION"), os.Getenv("CLAUDE_CODE_SESSION_ID"))
}

// DetectActor returns ADC_ACTOR; "agent" inside Claude Code; otherwise
// "human:<login>".
func DetectActor() string {
	if a := os.Getenv("ADC_ACTOR"); a != "" {
		return a
	}
	if os.Getenv("CLAUDECODE") == "1" {
		return "agent"
	}
	if u, err := user.Current(); err == nil && u.Username != "" {
		return "human:" + u.Username
	}
	return "human"
}

func (c *Client) detectCommit() string {
	if v := os.Getenv("ADC_COMMIT"); v != "" {
		return v
	}
	if c.commit == nil {
		s := gitinfo.ShortHead(c.Cfg.Root)
		c.commit = &s
	}
	return *c.commit
}

// detectBranch returns ADC_BRANCH or the checked-out git branch.
func (c *Client) detectBranch() string {
	if v := os.Getenv("ADC_BRANCH"); v != "" {
		return v
	}
	if c.branch == nil {
		s := gitinfo.Branch(c.Cfg.Root)
		c.branch = &s
	}
	return *c.branch
}
