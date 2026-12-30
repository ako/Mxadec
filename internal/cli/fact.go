package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/ako/mxadec/adc"
	"github.com/ako/mxadec/facts"
)

const factUsage = `adc fact records what an agent understood and built, as facts a
business user can trace: requirements, personas, rules, components,
tests, and the links between them.

Usage:
  adc fact add <type> <title> [-b body] [-s status] [-t tag]... [-a anchor]... [-l rel:ID]...
  adc fact batch <file|->         add many facts at once; links may name "@alias"es
  adc fact link <from> <rel> <to> [--note text]
  adc fact unlink <from> <rel> <to>
  adc fact set <id> [-s status] [--title t] [-b body] [-t tag]... [-a anchor]...
  adc fact show <id>              a fact, its links, and what links to it
  adc fact list [--type T] [--status S] [--tag T] [--json]
  adc fact types                  the fact types, statuses and relations
  adc fact sync [--sink NAME]     read other clones' facts from the lake, so ids continue after theirs

A link reads "FROM <rel> TO": "TST-003 verifies REQ-007". Another
project's fact is named by its global id: adc://github.com/acme/billing#REQ-004.
`

func cmdFact(env Env, args []string) error {
	if len(args) == 0 {
		fmt.Fprint(env.Stderr, factUsage)
		return errUsage
	}
	sub := map[string]func(Env, []string) error{
		"add":    cmdFactAdd,
		"batch":  cmdFactBatch,
		"link":   cmdFactLink,
		"unlink": cmdFactUnlink,
		"set":    cmdFactSet,
		"show":   cmdFactShow,
		"list":   cmdFactList,
		"types":  cmdFactTypes,
		"sync":   cmdFactSync,
	}
	switch args[0] {
	case "-h", "--help", "help":
		fmt.Fprint(env.Stdout, factUsage)
		return nil
	}
	fn, ok := sub[args[0]]
	if !ok {
		fmt.Fprintf(env.Stderr, "adc fact: unknown subcommand %q\n\n%s", args[0], factUsage)
		return errUsage
	}
	return fn(env, args[1:])
}

// provenance adds the flags every writing fact command shares.
type provenance struct{ session, actor, tool *string }

func provFlags(fs *flag.FlagSet) provenance {
	return provenance{
		session: fs.String("session", "", "agent session id; default ADC_SESSION or the Claude Code session"),
		actor:   fs.String("actor", "", "who recorded it: agent or human:<id>"),
		tool:    fs.String("tool", "", "producer and version, e.g. claude-code/2.1"),
	}
}

func (p provenance) options() adc.Options {
	return adc.Options{Session: *p.session, Actor: *p.actor, Tool: *p.tool}
}

// strFlag registers a string flag under a long and a short name.
func strFlag(fs *flag.FlagSet, long, short, usage string) *string {
	v := fs.String(long, "", usage)
	if short != "" {
		fs.StringVar(v, short, "", "short for --"+long)
	}
	return v
}

func multiFlag(fs *flag.FlagSet, long, short, usage string) *[]string {
	var v multi
	fs.Var(&v, long, usage)
	if short != "" {
		fs.Var(&v, short, "short for --"+long)
	}
	return (*[]string)(&v)
}

// setFlags reports which flags were given, so "--body ”" can clear a body.
func setFlags(fs *flag.FlagSet) map[string]bool {
	m := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { m[f.Name] = true })
	return m
}

func factClient(env Env, cfgPath string) (*adc.Client, error) {
	c, err := adc.Open(env.Dir, cfgPath)
	if err != nil {
		return nil, err
	}
	if c.Disabled() {
		return nil, errors.New("adc is disabled here (no .adc.toml or user config, or ADC_DISABLED is set): facts are not recorded")
	}
	return c, nil
}

func cmdFactAdd(env Env, args []string) error {
	fs, cfgPath := flags(env, "fact add", "fact add <type> <title> [flags]")
	body := strFlag(fs, "body", "b", "longer text: the agent's reading, acceptance criteria")
	status := strFlag(fs, "status", "s", "status; default the type's first status")
	tags := multiFlag(fs, "tag", "t", "tag (repeatable); tag security rules 'security'")
	anchors := multiFlag(fs, "anchor", "a", "where it lives: path, path:line, module/page name (repeatable)")
	links := multiFlag(fs, "link", "l", "link REL:ID from the new fact (repeatable), e.g. derived_from:SRC-001")
	source := fs.String("source", "", "quote or reference from the source it came from")
	id := fs.String("id", "", "use this id instead of allocating one")
	asJSON := fs.Bool("json", false, "print the fact as JSON")
	noSync := fs.Bool("no-sync", false, "do not read other clones' facts from the lake first")
	prov := provFlags(fs)
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) < 2 {
		fs.Usage()
		return errUsage
	}
	spec := adc.FactSpec{ID: *id, Type: pos[0], Title: strings.Join(pos[1:], " "), Body: *body,
		Status: *status, Tags: *tags, Anchors: *anchors, Source: *source}
	for _, l := range *links {
		ls, err := adc.ParseLink(l)
		if err != nil {
			return err
		}
		spec.Links = append(spec.Links, ls)
	}
	c, err := factClient(env, *cfgPath)
	if err != nil {
		return err
	}
	if !*noSync && spec.ID == "" {
		syncBeforeAdd(env, c)
	}
	added, err := c.AddFacts([]adc.FactSpec{spec}, prov.options())
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(env.Stdout, added[0])
	}
	fmt.Fprintln(env.Stdout, added[0].ID)
	return nil
}

// batchFile is what "adc fact batch" reads: a list of facts, or an object
// with facts and extra links between existing facts.
type batchFile struct {
	Facts []adc.FactSpec `json:"facts"`
	Links []struct {
		From string `json:"from"`
		Rel  string `json:"rel"`
		To   string `json:"to"`
		Note string `json:"note,omitempty"`
	} `json:"links"`
}

func cmdFactBatch(env Env, args []string) error {
	fs, cfgPath := flags(env, "fact batch", "fact batch <file|-> [flags]")
	asJSON := fs.Bool("json", false, "print the added facts as JSON")
	noSync := fs.Bool("no-sync", false, "do not read other clones' facts from the lake first")
	prov := provFlags(fs)
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		fs.Usage()
		return errUsage
	}
	var raw []byte
	if pos[0] == "-" {
		raw, err = io.ReadAll(env.Stdin)
	} else {
		raw, err = os.ReadFile(pos[0])
	}
	if err != nil {
		return err
	}
	var bf batchFile
	if t := strings.TrimSpace(string(raw)); strings.HasPrefix(t, "[") {
		err = json.Unmarshal(raw, &bf.Facts)
	} else {
		dec := json.NewDecoder(strings.NewReader(t))
		dec.DisallowUnknownFields()
		err = dec.Decode(&bf)
	}
	if err != nil {
		return fmt.Errorf("%s: %w", pos[0], err)
	}
	if len(bf.Facts) == 0 && len(bf.Links) == 0 {
		return errors.New("nothing to add: the batch has no facts and no links")
	}
	c, err := factClient(env, *cfgPath)
	if err != nil {
		return err
	}
	o := prov.options()
	var added []*facts.Fact
	if len(bf.Facts) > 0 && !*noSync {
		syncBeforeAdd(env, c)
	}
	if len(bf.Facts) > 0 {
		if added, err = c.AddFacts(bf.Facts, o); err != nil {
			return err
		}
	}
	alias := map[string]string{}
	for i, s := range bf.Facts {
		if s.Alias != "" {
			alias["@"+strings.TrimPrefix(s.Alias, "@")] = added[i].ID
		}
	}
	resolve := func(id string) string {
		if v, ok := alias[id]; ok {
			return v
		}
		return id
	}
	for _, l := range bf.Links {
		if _, err := c.Link(resolve(l.From), l.Rel, resolve(l.To), l.Note, o); err != nil {
			return err
		}
	}
	if *asJSON {
		return printJSON(env.Stdout, added)
	}
	for i, f := range added {
		if a := bf.Facts[i].Alias; a != "" {
			fmt.Fprintf(env.Stdout, "%s\t@%s\t%s\n", f.ID, strings.TrimPrefix(a, "@"), f.Title)
		} else {
			fmt.Fprintf(env.Stdout, "%s\t\t%s\n", f.ID, f.Title)
		}
	}
	return nil
}

func cmdFactLink(env Env, args []string) error {
	fs, cfgPath := flags(env, "fact link", "fact link <from> <rel> <to> [--note text]")
	note := fs.String("note", "", "why the link holds")
	prov := provFlags(fs)
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 3 {
		fs.Usage()
		return errUsage
	}
	c, err := factClient(env, *cfgPath)
	if err != nil {
		return err
	}
	changed, err := c.Link(pos[0], pos[1], pos[2], *note, prov.options())
	if err != nil {
		return err
	}
	if !changed {
		fmt.Fprintf(env.Stderr, "adc fact link: %s %s %s already recorded\n", pos[0], pos[1], pos[2])
	}
	return nil
}

func cmdFactUnlink(env Env, args []string) error {
	fs, cfgPath := flags(env, "fact unlink", "fact unlink <from> <rel> <to>")
	prov := provFlags(fs)
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 3 {
		fs.Usage()
		return errUsage
	}
	c, err := factClient(env, *cfgPath)
	if err != nil {
		return err
	}
	changed, err := c.Unlink(pos[0], pos[1], pos[2], prov.options())
	if err != nil {
		return err
	}
	if !changed {
		fmt.Fprintf(env.Stderr, "adc fact unlink: %s has no %s link to %s\n", pos[0], pos[1], pos[2])
	}
	return nil
}

func cmdFactSet(env Env, args []string) error {
	fs, cfgPath := flags(env, "fact set", "fact set <id> [flags]")
	title := fs.String("title", "", "new title")
	body := strFlag(fs, "body", "b", "new body")
	status := strFlag(fs, "status", "s", "new status, e.g. built, verified, passing")
	tags := multiFlag(fs, "tag", "t", "tag to add (repeatable)")
	anchors := multiFlag(fs, "anchor", "a", "anchor to add (repeatable)")
	source := fs.String("source", "", "new source reference")
	prov := provFlags(fs)
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		fs.Usage()
		return errUsage
	}
	given := setFlags(fs)
	s := adc.SetSpec{Status: *status, Tags: *tags, Anchors: *anchors}
	if given["title"] {
		s.Title = title
	}
	if given["body"] || given["b"] {
		s.Body = body
	}
	if given["source"] {
		s.Source = source
	}
	c, err := factClient(env, *cfgPath)
	if err != nil {
		return err
	}
	ch, err := c.Set(pos[0], s, prov.options())
	if err != nil {
		return err
	}
	if ch.Empty() {
		fmt.Fprintf(env.Stderr, "adc fact set: %s unchanged\n", pos[0])
	} else if ch.Status != nil {
		fmt.Fprintf(env.Stdout, "%s: %s -> %s\n", pos[0], ch.Status.From, ch.Status.To)
	}
	return nil
}

func cmdFactShow(env Env, args []string) error {
	fs, cfgPath := flags(env, "fact show", "fact show <id> [--json]")
	asJSON := fs.Bool("json", false, "print the fact as JSON")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		fs.Usage()
		return errUsage
	}
	c, err := factClient(env, *cfgPath)
	if err != nil {
		return err
	}
	b, err := c.Book()
	if err != nil {
		return err
	}
	f := b.Facts[pos[0]]
	if f == nil {
		return fmt.Errorf("%s does not exist", pos[0])
	}
	if *asJSON {
		return printJSON(env.Stdout, f)
	}
	w := env.Stdout
	fmt.Fprintf(w, "%s  %s  [%s]\n%s\n", f.ID, f.Type, f.Status, f.Title)
	if f.Body != "" {
		fmt.Fprintf(w, "\n%s\n", f.Body)
	}
	if f.Source != "" {
		fmt.Fprintf(w, "\nsource:  %s\n", f.Source)
	}
	if len(f.Tags) > 0 {
		fmt.Fprintf(w, "tags:    %s\n", strings.Join(f.Tags, ", "))
	}
	if len(f.Anchors) > 0 {
		fmt.Fprintf(w, "anchors: %s\n", strings.Join(f.Anchors, ", "))
	}
	title := func(id string) string {
		if g := b.Facts[id]; g != nil {
			return g.Title
		}
		return ""
	}
	if len(f.Links) > 0 {
		fmt.Fprintln(w, "\nlinks:")
		for _, l := range f.Links {
			fmt.Fprintf(w, "  %s %s  %s\n", l.Rel, l.To, title(l.To))
		}
	}
	if in := b.Incoming(f.ID); len(in) > 0 {
		fmt.Fprintln(w, "\nlinked from:")
		for _, p := range in {
			fmt.Fprintf(w, "  %s %s  %s\n", p[0], p[1], title(p[0]))
		}
	}
	return nil
}

func cmdFactList(env Env, args []string) error {
	fs, cfgPath := flags(env, "fact list", "fact list [--type T] [--status S] [--tag T] [--json]")
	typ := fs.String("type", "", "only this type")
	status := fs.String("status", "", "only this status")
	tag := fs.String("tag", "", "only facts with this tag")
	asJSON := fs.Bool("json", false, "print the facts as JSON")
	if _, err := parse(fs, args); err != nil {
		return err
	}
	if *typ != "" {
		if err := facts.CheckType(*typ); err != nil {
			return err
		}
	}
	c, err := factClient(env, *cfgPath)
	if err != nil {
		return err
	}
	b, err := c.Book()
	if err != nil {
		return err
	}
	var out []*facts.Fact
	for _, f := range b.Sorted() {
		if (*typ == "" || f.Type == *typ) && (*status == "" || f.Status == *status) && (*tag == "" || contains(f.Tags, *tag)) {
			out = append(out, f)
		}
	}
	if *asJSON {
		if out == nil {
			out = []*facts.Fact{}
		}
		return printJSON(env.Stdout, out)
	}
	w := newTab(env.Stdout)
	for _, f := range out {
		fmt.Fprintf(w, "%s\t%s\t%s\n", f.ID, f.Status, f.Title)
	}
	return w.Flush()
}

func cmdFactTypes(env Env, args []string) error {
	fs := newFlagSet(env, "fact types", "fact types")
	if _, err := parse(fs, args); err != nil {
		return err
	}
	w := newTab(env.Stdout)
	fmt.Fprintln(w, "TYPE\tPREFIX\tSTATUSES (first is the default)\tABOUT")
	for _, t := range sortedTypes() {
		ti := facts.Types[t]
		st := append([]string{ti.Default}, without(ti.Statuses, ti.Default)...)
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", t, ti.Prefix, strings.Join(st, ","), ti.About)
	}
	fmt.Fprintln(w, "\nRELATION\tMEANING (FROM <rel> TO)")
	for _, r := range sortedRels() {
		fmt.Fprintf(w, "%s\t%s\n", r, facts.Rels[r])
	}
	return w.Flush()
}

// sortedTypes lists types in the order a reading of a PRD produces them.
func sortedTypes() []string {
	return []string{"source", "persona", "requirement", "rule", "decision", "assumption", "question",
		"component", "integration", "test", "milestone", "slice", "risk"}
}

func sortedRels() []string {
	return []string{"derived_from", "refines", "part_of", "implements", "verifies", "depends_on", "constrains",
		"decided_by", "assumes", "answers", "concerns", "supersedes", "mitigates", "relates_to"}
}

func without(in []string, s string) []string {
	var out []string
	for _, v := range in {
		if v != s {
			out = append(out, v)
		}
	}
	return out
}

func contains(in []string, s string) bool {
	for _, v := range in {
		if v == s {
			return true
		}
	}
	return false
}

func printJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

// SyncMaxAge is how old the last sync may be before adding a fact syncs
// again; SyncTimeout bounds that sync, so an agent never waits long.
var (
	SyncMaxAge  = 10 * time.Minute
	SyncTimeout = 5 * time.Second
)

// syncBeforeAdd reads other clones' facts when the last sync is stale, so
// new ids continue after theirs. Failing is not an error: the fact is
// still recorded, and a clash shows in trace.conflicts and the next sync.
func syncBeforeAdd(env Env, c *adc.Client) {
	ctx, cancel := context.WithTimeout(env.Ctx, SyncTimeout)
	defer cancel()
	res, err := c.SyncIfStale(ctx, SyncMaxAge)
	if err != nil {
		fmt.Fprintf(env.Stderr, "adc fact: could not read other clones' facts (%v); new ids may clash with theirs\n", err)
		return
	}
	if res != nil {
		for _, cf := range res.NewConflicts {
			fmt.Fprintf(env.Stderr, "adc fact: %s here is %q, but another clone added %q under that id\n", cf.ID, cf.Ours, cf.Theirs)
		}
	}
}

func cmdFactSync(env Env, args []string) error {
	fs, cfgPath := flags(env, "fact sync", "fact sync [--sink NAME] [--quiet] [--json]")
	only := fs.String("sink", "", "read from this sink; default the first with sync set")
	quiet := fs.Bool("quiet", false, "print only conflicts and errors")
	asJSON := fs.Bool("json", false, "print the result as JSON")
	if _, err := parse(fs, args); err != nil {
		return err
	}
	c, err := factClient(env, *cfgPath)
	if err != nil {
		return err
	}
	res, err := c.Sync(env.Ctx, *only)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(env.Stdout, res)
	}
	if !*quiet {
		fmt.Fprintf(env.Stdout, "%s: %d fact events in the lake; applied %d from %d other clone(s), %d new fact(s)\n",
			res.Sink, res.Read, res.Applied, res.Clones, len(res.NewFacts))
		if len(res.NewFacts) > 0 {
			fmt.Fprintf(env.Stdout, "  new: %s\n", strings.Join(res.NewFacts, " "))
		}
	}
	if len(res.Conflicts) > 0 {
		fmt.Fprintf(env.Stderr, "%d id(s) used by another clone for a different fact:\n", len(res.Conflicts))
		for _, cf := range res.Conflicts {
			fmt.Fprintf(env.Stderr, "  %s  here: %q  clone %s: %q (%s)\n", cf.ID, cf.Ours, short(cf.Stream), cf.Theirs, cf.At)
		}
		fmt.Fprintln(env.Stderr, "Their events about these ids are left out here; trace.conflicts shows them in the lake.")
	}
	return nil
}

func short(s string) string {
	if len(s) > 8 {
		return s[:8]
	}
	return s
}
