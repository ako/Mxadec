package cli

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/ako/mxadec/config"
	"github.com/ako/mxadec/event"
	"github.com/ako/mxadec/internal/gitinfo"
)

func cmdTail(env Env, args []string) error {
	fs, cfgPath := flags(env, "tail", "tail [--type fact.*] [-n 10] [--follow=false] [--format json|short]")
	types := stringsFlag(fs, "type", "only events whose type matches this glob, e.g. fact.* (repeatable)")
	n := fs.Int("n", 10, "show this many existing events first")
	follow := fs.Bool("follow", true, "keep printing new events as they arrive")
	format := fs.String("format", "json", "json (one envelope per line) or short")
	poll := fs.Duration("poll", 500*time.Millisecond, "how often to look for new events")
	if _, err := parse(fs, args); err != nil {
		return err
	}
	if *format != "json" && *format != "short" {
		return fmt.Errorf("--format must be json or short")
	}
	c, err := openClient(env, *cfgPath)
	if err != nil {
		return err
	}
	match := func(e *event.Event) bool {
		if len(*types) == 0 {
			return true
		}
		for _, p := range *types {
			if ok, _ := path.Match(p, e.Type); ok {
				return true
			}
			if ok, _ := path.Match(p, event.ShortType(e.Type)); ok {
				return true
			}
		}
		return false
	}
	out := bufio.NewWriter(env.Stdout)
	show := func(e *event.Event) {
		if *format == "short" {
			fmt.Fprintf(out, "%6d  %s  %-28s %-10s %s\n", e.Seq, event.FormatTime(e.Time), event.ShortType(e.Type), e.Subject, e.Actor)
			return
		}
		b, _ := e.MarshalJSON()
		out.Write(b)
		out.WriteByte('\n')
	}

	// Print the last n matching events.
	var ring []*event.Event
	var last int64
	if err := c.Outbox.Scan(1, func(e *event.Event) bool {
		last = e.Seq
		if *n > 0 && match(e) {
			ring = append(ring, e)
			if len(ring) > *n {
				ring = ring[1:]
			}
		}
		return true
	}); err != nil {
		return err
	}
	for _, e := range ring {
		show(e)
	}
	out.Flush()
	if !*follow {
		return nil
	}
	for {
		select {
		case <-env.Ctx.Done():
			return nil
		case <-time.After(*poll):
		}
		if err := c.Outbox.Scan(last+1, func(e *event.Event) bool {
			last = e.Seq
			if match(e) {
				show(e)
			}
			return true
		}); err != nil {
			return err
		}
		out.Flush()
	}
}

func cmdValidate(env Env, args []string) error {
	fs, cfgPath := flags(env, "validate", "validate [file|-] [--strict]")
	strict := fs.Bool("strict", false, "treat warnings as errors")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 1 {
		fs.Usage()
		return errUsage
	}
	errs, warns := 0, 0
	tally := func(where string, ps []event.Problem) {
		for _, p := range ps {
			if p.Warning {
				warns++
			} else {
				errs++
			}
			fmt.Fprintf(env.Stdout, "%s: %s\n", where, p)
		}
	}

	if len(pos) == 1 {
		var r io.Reader = env.Stdin
		name := "stdin"
		if pos[0] != "-" {
			f, err := os.Open(pos[0])
			if err != nil {
				return err
			}
			defer f.Close()
			r, name = f, pos[0]
		}
		br := bufio.NewReaderSize(r, 1<<20)
		for ln := 1; ; ln++ {
			line, rerr := br.ReadBytes('\n')
			if len(bytes.TrimSpace(line)) > 0 {
				var e event.Event
				if err := json.Unmarshal(line, &e); err != nil {
					tally(fmt.Sprintf("%s:%d", name, ln), []event.Problem{{Msg: err.Error()}})
				} else {
					tally(fmt.Sprintf("%s:%d", name, ln), event.Validate(&e))
				}
			}
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				return rerr
			}
		}
	} else {
		cfg, err := loadConfig(env, *cfgPath)
		if err != nil {
			return err // Load already checks the config, including for secrets
		}
		name := cfg.File
		if name == "" {
			name = cfg.UserFile + " (user config, source " + cfg.Project.Source + ")"
		} else if cfg.UserFile != "" {
			name += " with " + cfg.UserFile
		}
		fmt.Fprintf(env.Stdout, "%s: ok\n", name)
		c, err := openClient(env, *cfgPath)
		if err != nil {
			return err
		}
		n := 0
		if err := c.Outbox.Scan(1, func(e *event.Event) bool {
			n++
			tally(fmt.Sprintf("outbox seq %d", e.Seq), event.Validate(e))
			return true
		}); err != nil {
			return err
		}
		fmt.Fprintf(env.Stdout, "outbox: %d events checked\n", n)
	}
	fmt.Fprintf(env.Stdout, "%d error(s), %d warning(s)\n", errs, warns)
	if errs > 0 || (*strict && warns > 0) {
		return errSilent
	}
	return nil
}

// SourceFromRemote turns a git remote URL into an adc source URI.
func SourceFromRemote(remote string) string { return gitinfo.SourceFromRemote(remote) }

func cmdInit(env Env, args []string) error {
	fs, _ := flags(env, "init", "init [--source adc://host/owner/repo] [--force]")
	source := fs.String("source", "", "project source URI; default derived from the git origin remote")
	force := fs.Bool("force", false, "overwrite an existing .adc.toml")
	user := fs.Bool("user", false, "write the user config, which applies in every repository, instead")
	lake := fs.String("lake", "", "with --user: the lake's event endpoint, e.g. https://lake.example.com/events/adc")
	if _, err := parse(fs, args); err != nil {
		return err
	}
	if *user {
		return initUser(env, *lake, *force)
	}
	root := env.Dir
	if out, err := gitOut(env.Dir, "rev-parse", "--show-toplevel"); err == nil {
		root = out
	}
	if *source == "" {
		if remote, err := gitOut(root, "remote", "get-url", "origin"); err == nil {
			*source = SourceFromRemote(remote)
		}
	}
	if *source == "" {
		return fmt.Errorf("could not derive the source from a git remote; pass --source adc://host/owner/repo")
	}
	p := filepath.Join(root, config.FileName)
	if _, err := os.Stat(p); err == nil && !*force {
		return fmt.Errorf("%s exists; use --force to overwrite", p)
	}
	if err := os.WriteFile(p, []byte(fmt.Sprintf(config.Template, *source)), 0o644); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "wrote %s (source %s)\n", p, *source)

	gi := filepath.Join(root, ".gitignore")
	b, _ := os.ReadFile(gi)
	if !regexp.MustCompile(`(?m)^/?\.adc/?\s*$`).Match(b) {
		f, err := os.OpenFile(gi, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		prefix := ""
		if len(b) > 0 && b[len(b)-1] != '\n' {
			prefix = "\n"
		}
		fmt.Fprintf(f, "%s# adc outbox and shipping state\n.adc/\n", prefix)
		f.Close()
		fmt.Fprintf(env.Stdout, "added .adc/ to %s\n", gi)
	}
	return nil
}

func gitOut(dir string, args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.Output()
	return strings.TrimSpace(string(out)), err
}

func initUser(env Env, lake string, force bool) error {
	if lake == "" {
		return fmt.Errorf("--user needs --lake URL, the lake's event endpoint")
	}
	if !strings.HasPrefix(lake, "https://") && !strings.HasPrefix(lake, "http://") {
		return fmt.Errorf("--lake %q must be an http(s) URL", lake)
	}
	p := config.UserFile()
	if p == "" {
		return fmt.Errorf("no home directory; set ADC_USER_CONFIG")
	}
	if _, err := os.Stat(p); err == nil && !force {
		return fmt.Errorf("%s exists; use --force to overwrite", p)
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	tok := filepath.ToSlash(filepath.Join(filepath.Dir(p), "lake-token"))
	if err := os.WriteFile(p, []byte(fmt.Sprintf(config.UserTemplate, lake, tok)), 0o644); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "wrote %s (lake %s)\nPut the lake's token in %s, readable only by you (chmod 600).\n", p, lake, tok)
	return nil
}
