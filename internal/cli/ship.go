package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/signal"
	"syscall"
	"time"

	"github.com/ako/mxadec/adc"
	"github.com/ako/mxadec/ship"
)

func newShipper(env Env, c *adc.Client) *ship.Shipper {
	return &ship.Shipper{
		Cfg: c.Cfg, Outbox: c.Outbox, UserAgent: adc.UserAgent(),
		Log: func(f string, a ...any) {
			fmt.Fprintf(env.Stderr, time.Now().Format("15:04:05")+" "+f+"\n", a...)
		},
	}
}

func cmdShip(env Env, args []string) error {
	fs, cfgPath := flags(env, "ship", "ship [--sink NAME] [--once]")
	only := fs.String("sink", "", "ship only this sink (even if disabled)")
	once := fs.Bool("once", false, "make one pass and exit, without retrying (for hooks and CI)")
	maxWait := fs.Duration("max-wait", 0, "without --once: give up retrying after this long (0 = no limit)")
	quiet := fs.Bool("quiet", false, "print nothing when all goes well")
	bg := fs.Bool("background", false, "start a detached 'ship --once --quiet' and return at once (for hooks)")
	if _, err := parse(fs, args); err != nil {
		return err
	}
	if *bg {
		return shipInBackground(env.Dir, *cfgPath)
	}
	c, err := openClient(env, *cfgPath)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(env.Ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if *maxWait > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *maxWait)
		defer cancel()
	}
	s := newShipper(env, c)

	for attempt := 1; ; attempt++ {
		res, err := s.Once(ctx, *only)
		if errors.Is(err, ship.ErrBusy) {
			if !*quiet {
				fmt.Fprintln(env.Stderr, "adc ship:", err, "- leaving the work to it")
			}
			return nil
		}
		if err != nil {
			return err
		}
		failed, retryable := report(env, res, *quiet)
		if failed == 0 {
			return nil
		}
		if *once || retryable == 0 || ctx.Err() != nil {
			return errSilent
		}
		d := ship.Backoff(attempt)
		fmt.Fprintf(env.Stderr, "adc ship: retrying in %s\n", d.Round(time.Second))
		select {
		case <-ctx.Done():
			return errSilent
		case <-time.After(d):
		}
	}
}

// report prints one line per sink and counts failures.
func report(env Env, res []ship.Result, quiet bool) (failed, retryable int) {
	for _, r := range res {
		if r.Busy {
			if !quiet {
				fmt.Fprintf(env.Stdout, "%s: left to the shipper already running\n", r.Sink)
			}
			continue
		}
		if r.Err != nil {
			failed++
			if !r.Fatal {
				retryable++
			}
			fmt.Fprintf(env.Stderr, "%s: shipped %d, then failed: %v\n", r.Sink, r.Shipped, r.Err)
			continue
		}
		if quiet {
			continue
		}
		line := fmt.Sprintf("%s: shipped %d", r.Sink, r.Shipped)
		if r.Skipped > 0 {
			line += fmt.Sprintf(", skipped %d (filtered)", r.Skipped)
		}
		if r.Dead > 0 {
			line += fmt.Sprintf(", %d moved to dead letters", r.Dead)
		}
		fmt.Fprintln(env.Stdout, line)
	}
	return failed, retryable
}

func cmdDaemon(env Env, args []string) error {
	fs, cfgPath := flags(env, "daemon", "daemon [--sink NAME] [--poll 1s]")
	only := fs.String("sink", "", "ship only this sink")
	poll := fs.Duration("poll", time.Second, "how often to look for new events")
	if _, err := parse(fs, args); err != nil {
		return err
	}
	c, err := openClient(env, *cfgPath)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(env.Ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	s := newShipper(env, c)
	s.Poll = *poll
	s.Log("daemon: shipping from %s", c.Cfg.OutboxDir())
	return s.Daemon(ctx, *only)
}

func cmdReplay(env Env, args []string) error {
	fs, cfgPath := flags(env, "replay", "replay --sink NAME --from <id|time|start|seq:N>")
	name := fs.String("sink", "", "sink to rewind (required)")
	from := fs.String("from", "", "first event to resend: an event id, an RFC 3339 time or date, start, or seq:N (required)")
	if _, err := parse(fs, args); err != nil {
		return err
	}
	if *name == "" || *from == "" {
		fs.Usage()
		return errUsage
	}
	c, err := openClient(env, *cfgPath)
	if err != nil {
		return err
	}
	seq, err := ship.Replay(c.Cfg, c.Outbox, *name, *from)
	if err != nil {
		return err
	}
	last, _ := c.Outbox.LastSeq()
	fmt.Fprintf(env.Stdout, "sink %q will resend from seq %d (%d events); run 'adc ship' to send them\n", *name, seq, last-seq+1)
	return nil
}

func cmdStatus(env Env, args []string) error {
	fs, cfgPath := flags(env, "status", "status [--json]")
	asJSON := fs.Bool("json", false, "print JSON")
	if _, err := parse(fs, args); err != nil {
		return err
	}
	c, err := openClient(env, *cfgPath)
	if err != nil {
		return err
	}
	st, err := ship.GetStatus(c.Cfg, c.Outbox)
	if err != nil {
		return err
	}
	if *asJSON {
		enc := json.NewEncoder(env.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(st)
	}
	shared := "this worktree only"
	if st.Shared {
		shared = "shared by all worktrees of this clone"
	}
	branch := st.Branch
	if branch == "" {
		branch = "(detached)"
	}
	fmt.Fprintf(env.Stdout, "source    %s\noutbox    %s\n          %s; stream %s, seq %d-%d, %d segments\nworktree  %s on %s\n",
		st.Source, st.Outbox, shared, st.Stream, st.FirstSeq, st.LastSeq, st.Segments, st.Worktree, branch)
	if others := len(st.Worktrees); others > 1 {
		fmt.Fprintf(env.Stdout, "          %d worktrees ship from this outbox\n", others)
	}
	if st.ShipLocked {
		fmt.Fprintln(env.Stdout, "a shipper or daemon is serving the clone-wide sinks")
	}
	fmt.Fprintln(env.Stdout)
	w := newTab(env.Stdout)
	fmt.Fprintln(w, "SINK\tKIND\tSCOPE\tON\tOFFSET\tWAITING\tSHIPPED\tDEAD\tLAST SHIPPED\tLAST ERROR")
	for _, s := range st.Sinks {
		on := "yes"
		if !s.Enabled {
			on = "no"
		}
		lastErr := "-"
		if s.LastError != "" {
			lastErr = s.LastError
			if len(lastErr) > 80 {
				lastErr = lastErr[:80] + "…"
			}
			lastErr += " (" + ago(s.LastErrorAt) + ")"
			if !s.NextAttempt.IsZero() {
				lastErr += "; next try " + ago(s.NextAttempt)
			}
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d\t%d\t%d\t%d\t%s\t%s\n", s.Name, s.Kind, s.Scope, on, s.Offset, s.Waiting, s.Shipped, s.Dead, ago(s.LastShippedAt), lastErr)
	}
	w.Flush()
	// Events not yet at a remote sink exist only on this machine.
	var local int64
	for _, s := range st.Sinks {
		if s.Enabled && s.Kind != "file" && s.Waiting > local {
			local = s.Waiting
		}
	}
	if local > 0 {
		fmt.Fprintf(env.Stdout, "\nwarning: %d event(s) have not reached every remote sink and exist only on this machine; run 'adc ship' before deleting this clone\n", local)
	}
	for _, s := range st.Sinks {
		if s.Dead > 0 {
			fmt.Fprintf(env.Stdout, "\n%d event(s) for %q are in %s/%s.jsonl\n", s.Dead, s.Name, c.Cfg.DeadDir(), s.Name)
		}
	}
	return nil
}
