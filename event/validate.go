package event

import (
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

var (
	extName    = regexp.MustCompile(`^[a-z0-9]{1,20}$`)
	schemaName = regexp.MustCompile(`^adc://schema/[a-z0-9][a-z0-9._-]*/[0-9]+$`)
)

// Problem is one finding from Validate. Warnings do not make an event invalid.
type Problem struct {
	Warning bool
	Msg     string
}

func (p Problem) String() string {
	if p.Warning {
		return "warning: " + p.Msg
	}
	return "error: " + p.Msg
}

// Validate checks an event against the CloudEvents 1.0 envelope and the
// adc rules in the proposal.
func Validate(e *Event) []Problem {
	var ps []Problem
	bad := func(f string, a ...any) { ps = append(ps, Problem{Msg: fmt.Sprintf(f, a...)}) }
	warn := func(f string, a ...any) { ps = append(ps, Problem{Warning: true, Msg: fmt.Sprintf(f, a...)}) }

	if e.SpecVersion != SpecVersion {
		bad("specversion must be %q, got %q", SpecVersion, e.SpecVersion)
	}
	if e.ID == "" {
		bad("id is required")
	} else if _, err := ParseULID(e.ID); err != nil {
		warn("id %q is not a ULID", e.ID)
	}
	if e.Source == "" {
		bad("source is required")
	} else if u, err := url.Parse(e.Source); err != nil || u.Scheme == "" {
		bad("source %q is not an absolute URI", e.Source)
	}
	if e.Type == "" {
		bad("type is required")
	} else if !strings.HasPrefix(e.Type, TypePrefix) {
		warn("type %q lacks the %q prefix", e.Type, TypePrefix)
	}
	if e.Time.IsZero() {
		warn("time is missing")
	} else if _, off := e.Time.Zone(); off != 0 {
		warn("time is not UTC")
	}
	if e.DataSchema != "" && !schemaName.MatchString(e.DataSchema) {
		warn("dataschema %q is not of the form adc://schema/<name>/<major>", e.DataSchema)
	}
	if e.DataContentType != "" && e.DataContentType != "application/json" {
		warn("datacontenttype %q: adc expects application/json", e.DataContentType)
	}
	if len(e.Data) > 0 && !json.Valid(e.Data) {
		bad("data is not valid JSON")
	}
	if e.Actor != "" && e.Actor != "agent" && !strings.HasPrefix(e.Actor, "human") {
		warn("adcactor %q is neither \"agent\" nor \"human:<id>\"", e.Actor)
	}
	for k := range e.Extensions {
		if !extName.MatchString(k) {
			bad("extension attribute name %q must be 1-20 lowercase letters or digits", k)
		}
	}
	return ps
}

// HasErrors reports whether any problem is an error rather than a warning.
func HasErrors(ps []Problem) bool {
	for _, p := range ps {
		if !p.Warning {
			return true
		}
	}
	return false
}
