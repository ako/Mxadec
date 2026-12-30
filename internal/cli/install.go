package cli

import (
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/ako/mxadec/config"
)

//go:embed assets/SKILL.md
var claudeSkill string

// hookEvents are the Claude Code hook events adc installs for.
var hookEvents = []string{"SessionStart", "UserPromptSubmit", "Stop", "SubagentStop", "SessionEnd"}

func cmdInstall(env Env, args []string) error {
	return installCmd(env, args, false)
}

func cmdUninstall(env Env, args []string) error {
	return installCmd(env, args, true)
}

func installCmd(env Env, args []string, remove bool) error {
	verb := "install"
	if remove {
		verb = "uninstall"
	}
	fs := newFlagSet(env, verb, verb+" claude-code [--project] [--dry-run]")
	project := fs.Bool("project", false, "write to this repository's .claude/ (shared with everyone who clones it) instead of ~/.claude/")
	dry := fs.Bool("dry-run", false, "print what would change, change nothing")
	noHooks := fs.Bool("no-hooks", false, "install only the skill")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 || pos[0] != "claude-code" {
		fs.Usage()
		return errUsage
	}
	base, err := claudeDir(env, *project)
	if err != nil {
		return err
	}
	skill := filepath.Join(base, "skills", "adc-facts", "SKILL.md")
	settings := filepath.Join(base, "settings.json")
	say := func(f string, a ...any) {
		if *dry {
			f = "would " + f
		}
		fmt.Fprintf(env.Stdout, f+"\n", a...)
	}

	if remove {
		if _, err := os.Stat(skill); err == nil {
			say("remove %s", skill)
			if !*dry {
				if err := os.RemoveAll(filepath.Dir(skill)); err != nil {
					return err
				}
			}
		}
	} else {
		old, _ := os.ReadFile(skill)
		if string(old) != claudeSkill {
			say("write %s", skill)
			if !*dry {
				if err := os.MkdirAll(filepath.Dir(skill), 0o755); err != nil {
					return err
				}
				if err := os.WriteFile(skill, []byte(claudeSkill), 0o644); err != nil {
					return err
				}
			}
		}
	}
	if *noHooks && !remove {
		return nil
	}

	doc, err := readSettings(settings)
	if err != nil {
		return err
	}
	changed := setHooks(doc, hookCommand(), remove)
	if len(changed) == 0 {
		if !remove {
			fmt.Fprintf(env.Stdout, "hooks already in %s\n", settings)
		}
	} else {
		say("%s hooks for %s in %s", map[bool]string{false: "add", true: "remove"}[remove], strings.Join(changed, ", "), settings)
		if !*dry {
			if err := writeSettings(settings, doc); err != nil {
				return err
			}
		}
	}
	if !remove && !*dry {
		fmt.Fprintln(env.Stdout, "\nClaude Code sessions started from now on record facts and session events.")
		if _, err := os.Stat(config.UserFile()); err != nil {
			fmt.Fprintln(env.Stdout, "Events stay local until a sink is configured: run 'adc init --user --lake URL' to send them to a lake,\nor 'adc init' in a repository.")
		}
	}
	return nil
}

func claudeDir(env Env, project bool) (string, error) {
	if project {
		root, err := gitOut(env.Dir, "rev-parse", "--show-toplevel")
		if err != nil || root == "" {
			root = env.Dir
		}
		return filepath.Join(root, ".claude"), nil
	}
	if d := os.Getenv("CLAUDE_CONFIG_DIR"); d != "" {
		return d, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".claude"), nil
}

func readSettings(p string) (map[string]any, error) {
	raw, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]any{}, nil
	}
	if err != nil {
		return nil, err
	}
	doc := map[string]any{}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return doc, nil
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("%s is not valid JSON, so adc leaves it alone: %w", p, err)
	}
	return doc, nil
}

// writeSettings keeps a copy of the file as it was before adc first
// changed it, then writes atomically.
func writeSettings(p string, doc map[string]any) error {
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	if old, err := os.ReadFile(p); err == nil {
		bak := p + ".adc-backup"
		if _, err := os.Stat(bak); errors.Is(err, os.ErrNotExist) {
			if err := os.WriteFile(bak, old, 0o600); err != nil {
				return err
			}
		}
	}
	b, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	tmp := p + ".adc-tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

func isAdcHook(h any) bool {
	m, ok := h.(map[string]any)
	if !ok {
		return false
	}
	cmd, _ := m["command"].(string)
	return strings.Contains(cmd, " hook claude-code")
}

// setHooks adds (or removes) adc's hook for each event and returns the
// events it changed. Other hooks are left as they are.
func setHooks(doc map[string]any, command string, remove bool) []string {
	hooks, _ := doc["hooks"].(map[string]any)
	if hooks == nil {
		if remove {
			return nil
		}
		hooks = map[string]any{}
	}
	var changed []string
	for _, ev := range hookEvents {
		groups, _ := hooks[ev].([]any)
		found := false
		var kept []any
		for _, g := range groups {
			gm, ok := g.(map[string]any)
			if !ok {
				kept = append(kept, g)
				continue
			}
			hs, _ := gm["hooks"].([]any)
			var keep []any
			for _, h := range hs {
				if isAdcHook(h) {
					found = true
					if !remove {
						keep = append(keep, h)
					}
					continue
				}
				keep = append(keep, h)
			}
			if len(keep) == 0 && len(hs) > 0 {
				continue // a group that held only adc's hook
			}
			gm["hooks"] = keep
			kept = append(kept, gm)
		}
		switch {
		case remove && found:
			changed = append(changed, ev)
		case !remove && !found:
			kept = append(kept, map[string]any{"hooks": []any{
				map[string]any{"type": "command", "command": command, "timeout": 10},
			}})
			changed = append(changed, ev)
		}
		if len(kept) == 0 {
			delete(hooks, ev)
		} else {
			hooks[ev] = kept
		}
	}
	if len(hooks) == 0 {
		delete(doc, "hooks")
	} else {
		doc["hooks"] = hooks
	}
	return changed
}
