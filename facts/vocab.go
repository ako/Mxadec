// Package facts is the shared fact vocabulary agents record what they
// understood and built in: requirements, personas, rules, components,
// tests and the links between them. Types, statuses and relations match
// RoosterV2's tools/facts.py, so its history imports and lines up.
package facts

import (
	"fmt"
	"sort"
	"strings"
)

// TypeInfo describes one fact type.
type TypeInfo struct {
	Prefix   string   // id prefix, e.g. REQ
	Default  string   // status of a new fact
	Statuses []string // allowed statuses
	About    string
}

// Types are the fact types.
var Types = map[string]TypeInfo{
	"source":      {"SRC", "active", []string{"active", "outdated"}, "where facts come from: a PRD, a conversation, a ticket"},
	"persona":     {"PER", "active", []string{"active", "retired"}, "a kind of user"},
	"milestone":   {"MIL", "planned", []string{"planned", "in_progress", "done"}, "a delivery goal"},
	"slice":       {"SLC", "planned", []string{"planned", "in_progress", "done", "dropped"}, "a unit of delivery work"},
	"requirement": {"REQ", "accepted", []string{"proposed", "accepted", "built", "verified", "deferred", "dropped", "superseded"}, "what the product must do"},
	"rule":        {"RUL", "accepted", []string{"proposed", "accepted", "built", "verified", "dropped", "superseded"}, "a business or security rule (tag security rules 'security')"},
	"decision":    {"DEC", "accepted", []string{"proposed", "accepted", "superseded"}, "a choice made, by whom and why"},
	"assumption":  {"ASM", "open", []string{"open", "confirmed", "rejected"}, "something taken as true until confirmed"},
	"question":    {"QST", "open", []string{"open", "answered", "parked"}, "something to ask a human"},
	"integration": {"INT", "planned", []string{"planned", "stubbed", "built", "verified", "deferred", "superseded"}, "a connection to another system"},
	"test":        {"TST", "planned", []string{"planned", "passing", "failing", "skipped", "superseded"}, "a check of a requirement, rule or slice"},
	"risk":        {"RSK", "open", []string{"open", "mitigated", "accepted", "closed"}, "something that could go wrong"},
	"component":   {"CMP", "planned", []string{"planned", "built", "removed"}, "a part of the solution: module, page, service, microflow group"},
}

// Rels are the link relations, read as "FROM <rel> TO".
var Rels = map[string]string{
	"derived_from": "came from (a source, or a more general fact)",
	"refines":      "is a more detailed version of",
	"part_of":      "belongs to (slice -> milestone, requirement -> slice scope)",
	"implements":   "realises (slice/component -> requirement/rule)",
	"verifies":     "checks (test -> requirement/rule/slice)",
	"depends_on":   "needs to exist first",
	"constrains":   "limits (rule/decision -> requirement/slice)",
	"decided_by":   "was settled by (-> decision)",
	"assumes":      "relies on (X -> assumption): the fact that rests on the assumption points at it",
	"answers":      "resolves (decision -> question)",
	"concerns":     "is about / used by (-> persona, component)",
	"supersedes":   "replaces (new -> old); the old one is rejected/superseded, never deleted",
	"mitigates":    "reduces (-> risk)",
	"relates_to":   "loosely related",
}

// TypeOfID returns the type an id's prefix names, e.g. "requirement" for REQ-007.
func TypeOfID(id string) (string, bool) {
	p, _, ok := strings.Cut(id, "-")
	if !ok {
		return "", false
	}
	for t, ti := range Types {
		if ti.Prefix == p {
			return t, true
		}
	}
	return "", false
}

// CheckType returns an error for an unknown type.
func CheckType(t string) error {
	if _, ok := Types[t]; !ok {
		return fmt.Errorf("unknown fact type %q (one of: %s)", t, strings.Join(sortedKeys(Types), ", "))
	}
	return nil
}

// CheckStatus returns an error for a status the type does not allow.
func CheckStatus(t, status string) error {
	if err := CheckType(t); err != nil {
		return err
	}
	for _, s := range Types[t].Statuses {
		if s == status {
			return nil
		}
	}
	return fmt.Errorf("status %q not allowed for %s (one of: %s)", status, t, strings.Join(Types[t].Statuses, ", "))
}

// CheckRel returns an error for an unknown relation.
func CheckRel(rel string) error {
	if _, ok := Rels[rel]; !ok {
		return fmt.Errorf("unknown relation %q (one of: %s)", rel, strings.Join(sortedKeys(Rels), ", "))
	}
	return nil
}

// IsExternal reports whether a link target names a fact in another
// project, as a global id: adc://github.com/acme/billing#REQ-004.
func IsExternal(to string) bool { return strings.Contains(to, "://") && strings.Contains(to, "#") }

func sortedKeys[V any](m map[string]V) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}
