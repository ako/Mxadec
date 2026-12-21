package config

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/BurntSushi/toml"

	"github.com/ako/mxadec/internal/gitinfo"
)

// ErrOptedOut means the repository's .adc.toml sets project.enabled = false.
var ErrOptedOut = errors.New(FileName + " turns adc off for this repository")

// UserFile is the user config: ADC_USER_CONFIG, else
// $XDG_CONFIG_HOME/adc/config.toml, else ~/.config/adc/config.toml
// (%AppData%\adc\config.toml on Windows). Its sinks apply in every
// repository, so one file sends every agent's events to a central lake.
func UserFile() string {
	if p := os.Getenv("ADC_USER_CONFIG"); p != "" {
		return p
	}
	if x := os.Getenv("XDG_CONFIG_HOME"); x != "" {
		return filepath.Join(x, "adc", "config.toml")
	}
	if runtime.GOOS == "windows" {
		if d, err := os.UserConfigDir(); err == nil {
			return filepath.Join(d, "adc", "config.toml")
		}
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".config", "adc", "config.toml")
}

// stateHome holds outboxes for directories outside git that have no
// .adc.toml: $XDG_STATE_HOME/adc, else ~/.local/state/adc.
func stateHome() string {
	if x := os.Getenv("XDG_STATE_HOME"); x != "" {
		return filepath.Join(x, "adc")
	}
	if runtime.GOOS == "windows" {
		if d, err := os.UserCacheDir(); err == nil {
			return filepath.Join(d, "adc")
		}
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "state", "adc")
}

// loadUser reads the user config, or returns nil when there is none.
// It is checked only once merged, as part of a repository's config.
func loadUser() (*Config, error) {
	p := UserFile()
	if p == "" {
		return nil, nil
	}
	if _, err := os.Stat(p); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	c := &Config{}
	md, err := toml.DecodeFile(p, c)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", p, err)
	}
	if un := md.Undecoded(); len(un) > 0 {
		keys := make([]string, len(un))
		for i, k := range un {
			keys[i] = k.String()
		}
		return nil, fmt.Errorf("%s: unknown keys: %s", p, strings.Join(keys, ", "))
	}
	if c.Project.Source != "" {
		return nil, fmt.Errorf("%s: project.source belongs in a repository's %s; the user config derives it from the git remote", p, FileName)
	}
	if c.Outbox.Path != "" {
		return nil, fmt.Errorf("%s: outbox.path belongs in a repository's %s", p, FileName)
	}
	return c, nil
}

// UserSinks reports whether a repository takes the user config's sinks
// (project.user_sinks, default true).
func (c *Config) UserSinks() bool { return c.Project.UserSinks == nil || *c.Project.UserSinks }

// mergeUser adds the user's sinks a repository config does not define
// under the same name, and the user's redaction fields.
func (c *Config) mergeUser(u *Config) {
	if u == nil || !c.UserSinks() {
		return
	}
	for _, s := range u.Sinks {
		if _, ok := c.Sink(s.Name); !ok {
			s.FromUser = true
			c.Sinks = append(c.Sinks, s)
		}
	}
	c.Redact.Fields = append(c.Redact.Fields, u.Redact.Fields...)
	if c.Redact.Scan == nil {
		c.Redact.Scan = u.Redact.Scan
	}
	c.UserFile = UserFile()
}

// forDir builds a config for a directory with no .adc.toml from the user
// config: the source comes from the git remote, the outbox is the clone's
// shared one, or one under the state directory outside git.
func forDir(dir string, u *Config) (*Config, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	c := &Config{Outbox: u.Outbox, Redact: u.Redact, Project: Project{Classification: u.Project.Classification}}
	for _, s := range u.Sinks {
		s.FromUser = true
		c.Sinks = append(c.Sinks, s)
	}
	c.UserFile = UserFile()
	if top := gitinfo.TopLevel(dir); top != "" {
		c.Root = filepath.Clean(top)
		c.Project.Source = gitinfo.SourceFromRemote(gitinfo.OriginURL(c.Root))
		if c.Project.Source == "" {
			c.Project.Source = "adc://local/" + slug(filepath.Base(c.Root))
		}
	} else {
		c.Root = dir
		sum := sha256.Sum256([]byte(dir))
		c.Outbox.Path = filepath.Join(stateHome(), "dirs", hex.EncodeToString(sum[:8]), "outbox")
		c.Project.Source = "adc://local/" + slug(filepath.Base(dir))
	}
	c.applyDefaults()
	if err := c.Check(); err != nil {
		return nil, fmt.Errorf("%s: %w", c.UserFile, err)
	}
	return c, nil
}

func slug(s string) string {
	s = strings.ToLower(s)
	var b strings.Builder
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	if b.Len() == 0 {
		return "unnamed"
	}
	return b.String()
}

// UserTemplate is the user config written by adc init --user.
const UserTemplate = `# adc user config: applies in every repository. A repository's own
# .adc.toml adds to it (its sinks win on equal names), sets
# project.user_sinks = false to use only its own sinks, or
# project.enabled = false to record nothing.
#
# Events stay in a local outbox until a sink takes them; agents never
# wait on the network. Run 'adc status' to see what is waiting.

[project]
classification = "internal"   # the default for repositories without .adc.toml

# The central lake. The token lives in a file only you can read (or in an
# environment variable, auth = "env:ADC_LAKE_TOKEN"), never here. A file
# also reaches the background ships agent hooks start.
[[sink]]
name = "lake"
kind = "http"
url = "%s"
auth = "file:%s"
key = "source"                # sent as ?key=, so the lake partitions by project
# content = "metadata"        # session events without prompt and tool text (the
#                             # default for http); "full" sends them. Facts are
#                             # always sent whole.
# types = ["fact.*", "session.*"]
# Read other clones' facts back, so fact ids continue after theirs
# (adc fact sync; also before adding facts and when a session starts).
# The lake needs lake/duckgraphlake/adc_views.sql; a token that may read
# only trace.fact_log is enough for sync_auth.
# sync = "duckgraphlake"
# sync_auth = "file:/path/to/read-token"   # default: auth
`
