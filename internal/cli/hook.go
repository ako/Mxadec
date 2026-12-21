package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"

	"github.com/ako/mxadec/adc"
)

// claudeHook is the JSON Claude Code sends a hook on stdin. Only the
// fields adc records are listed; transcript_path and cwd are used but
// never recorded.
type claudeHook struct {
	SessionID      string `json:"session_id"`
	Cwd            string `json:"cwd"`
	HookEventName  string `json:"hook_event_name"`
	Source         string `json:"source"`          // SessionStart: startup, resume, clear, compact
	Reason         string `json:"reason"`          // SessionEnd
	Prompt         string `json:"prompt"`          // UserPromptSubmit
	Model          any    `json:"model"`           // SessionStart, in newer versions
	AgentType      string `json:"agent_type"`      // SubagentStop, in newer versions
	PermissionMode string `json:"permission_mode"` // all events, in newer versions
}

// claudeEvents maps Claude Code hook events to adc event types.
var claudeEvents = map[string]string{
	"SessionStart":     "session.started",
	"UserPromptSubmit": "session.prompted",
	"Stop":             "session.turn_ended",
	"SubagentStop":     "session.subagent_ended",
	"SessionEnd":       "session.ended",
}

// cmdHook is run by an agent's hooks. It records a session event and
// never fails the agent: problems go to stderr and the exit code is 0.
// It prints nothing on stdout, which Claude Code would add to the
// conversation.
func cmdHook(env Env, args []string) error {
	fs, cfgPath := flags(env, "hook", "hook claude-code   (reads the hook JSON on stdin)")
	noShip := fs.Bool("no-ship", false, "do not start a background ship after a turn or session ends")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 || pos[0] != "claude-code" {
		fs.Usage()
		return errUsage
	}
	if err := hookClaude(env, *cfgPath, !*noShip); err != nil {
		fmt.Fprintln(env.Stderr, "adc hook:", err)
	}
	return nil
}

func hookClaude(env Env, cfgPath string, shipAfter bool) error {
	raw, err := io.ReadAll(io.LimitReader(env.Stdin, 8<<20))
	if err != nil {
		return err
	}
	var h claudeHook
	if err := json.Unmarshal(raw, &h); err != nil {
		return fmt.Errorf("hook input is not JSON: %w", err)
	}
	typ, ok := claudeEvents[h.HookEventName]
	if !ok {
		return nil // an event adc does not record
	}
	dir := env.Dir
	if h.Cwd != "" {
		if st, err := os.Stat(h.Cwd); err == nil && st.IsDir() {
			dir = h.Cwd
		}
	}
	c, err := adc.Open(dir, cfgPath)
	if err != nil {
		return err
	}
	if c.Disabled() {
		return nil
	}
	data := map[string]any{"agent": "claude-code"}
	put := func(k, v string) {
		if v != "" {
			data[k] = v
		}
	}
	put("source", h.Source)
	put("reason", h.Reason)
	put("agent_type", h.AgentType)
	put("permission_mode", h.PermissionMode)
	if h.Model != nil {
		data["model"] = h.Model
	}
	if h.HookEventName == "UserPromptSubmit" {
		data["prompt_chars"] = len([]rune(h.Prompt))
		data["content"] = map[string]string{"prompt": h.Prompt}
	}
	o := adc.Options{Session: h.SessionID, Actor: "agent", Tool: "claude-code"}
	if _, err := c.Emit(typ, data, o); err != nil {
		return err
	}
	if shipAfter && (h.HookEventName == "Stop" || h.HookEventName == "SessionEnd" || h.HookEventName == "SubagentStop") {
		return shipInBackground(dir, cfgPath)
	}
	if h.HookEventName == "SessionStart" {
		// Learn other clones' fact ids before the agent records any.
		if s, _ := c.SyncSink(""); s != nil {
			return runInBackground(dir, cfgPath, "fact", "sync", "--quiet")
		}
	}
	return nil
}

// shipInBackground starts "adc ship --once --quiet" detached, so a hook
// returns at once and the agent never waits on the network.
func shipInBackground(dir, cfgPath string) error {
	return runInBackground(dir, cfgPath, "ship", "--once", "--quiet")
}

// runInBackground starts "adc <args>" detached and returns at once.
func runInBackground(dir, cfgPath string, args ...string) error {
	if os.Getenv("ADC_NO_BACKGROUND") != "" {
		return nil
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	if cfgPath != "" {
		args = append(args, "--config", cfgPath)
	}
	cmd := exec.Command(exe, args...)
	cmd.Dir = dir
	cmd.Stdin, cmd.Stdout, cmd.Stderr = nil, nil, nil
	cmd.Env = append(os.Environ(), "ADC_NO_BACKGROUND=1")
	detach(cmd)
	if err := cmd.Start(); err != nil {
		return err
	}
	return cmd.Process.Release()
}

// hookCommand is the command line hooks run.
func hookCommand() string {
	exe, err := os.Executable()
	if err != nil {
		return "adc hook claude-code"
	}
	if p, err := exec.LookPath("adc"); err == nil && sameFile(p, exe) {
		return "adc hook claude-code"
	}
	if strings.ContainsAny(exe, " \t\"'") {
		exe = `"` + exe + `"`
	}
	return exe + " hook claude-code"
}

func sameFile(a, b string) bool {
	sa, err1 := os.Stat(a)
	sb, err2 := os.Stat(b)
	return err1 == nil && err2 == nil && os.SameFile(sa, sb)
}
