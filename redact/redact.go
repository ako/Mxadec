// Package redact masks personal data and secrets in event payloads before
// they reach the outbox.
package redact

import (
	"bytes"
	"encoding/json"
	"io"
	"regexp"
	"strings"
)

// Mask replaces redacted values.
const Mask = "[REDACTED]"

// DefaultFields are payload keys whose values are always masked.
var DefaultFields = []string{
	"email", "e-mail", "mail", "author_email", "committer_email",
	"password", "passwd", "secret", "token", "access_token", "refresh_token",
	"api_key", "apikey", "authorization", "private_key",
}

// secretPatterns find secrets and personal data inside free text.
var secretPatterns = []*regexp.Regexp{
	regexp.MustCompile(`-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----`),
	regexp.MustCompile(`\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{36,}\b`),
	regexp.MustCompile(`\bgithub_pat_[A-Za-z0-9_]{40,}\b`),
	regexp.MustCompile(`\bsk-(?:ant-)?[A-Za-z0-9_-]{20,}\b`),
	regexp.MustCompile(`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`),
	regexp.MustCompile(`\bxox[abprs]-[A-Za-z0-9-]{10,}\b`),
	regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{35}\b`),
	regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b`),
	regexp.MustCompile(`(?i)\b(?:bearer|basic)\s+[A-Za-z0-9._~+/=-]{20,}`),
	regexp.MustCompile(`\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b`),
}

// Redactor masks deny-listed fields and secrets found by the scanner.
type Redactor struct {
	fields map[string]bool
	scan   bool
}

// New returns a Redactor for the given deny-listed field names (matched
// case-insensitively). scan enables the secret and email scanner.
func New(fields []string, scan bool) *Redactor {
	r := &Redactor{fields: map[string]bool{}, scan: scan}
	for _, f := range fields {
		r.fields[strings.ToLower(f)] = true
	}
	return r
}

// ContainsSecret reports whether s matches the secret scanner. Email
// addresses do not count as secrets here.
func ContainsSecret(s string) bool {
	for _, p := range secretPatterns[:len(secretPatterns)-1] {
		if p.MatchString(s) {
			return true
		}
	}
	return false
}

// Text masks secrets and emails in a string.
func (r *Redactor) Text(s string) (string, bool) {
	if !r.scan {
		return s, false
	}
	changed := false
	for _, p := range secretPatterns {
		if p.MatchString(s) {
			s = p.ReplaceAllString(s, Mask)
			changed = true
		}
	}
	return s, changed
}

// JSON masks a JSON payload. It returns the input bytes unchanged when
// nothing matched, and otherwise a re-encoded copy that keeps key order.
func (r *Redactor) JSON(raw json.RawMessage) (json.RawMessage, bool, error) {
	if len(raw) == 0 {
		return raw, false, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	v, err := readValue(dec)
	if err != nil {
		return raw, false, err
	}
	if !r.walk(&v, "") {
		return raw, false, nil
	}
	var b bytes.Buffer
	if err := writeValue(&b, v); err != nil {
		return raw, false, err
	}
	return b.Bytes(), true, nil
}

// value is an order-preserving JSON value.
type value struct {
	kind byte // 'o' object, 'a' array, 's' string, 'l' literal (number, bool, null)
	keys []string
	vals []value
	str  string
	lit  any
}

func (r *Redactor) walk(v *value, key string) bool {
	changed := false
	if key != "" && r.fields[strings.ToLower(key)] && !(v.kind == 'l' && v.lit == nil) {
		*v = value{kind: 's', str: Mask}
		return true
	}
	switch v.kind {
	case 'o':
		for i := range v.vals {
			if r.walk(&v.vals[i], v.keys[i]) {
				changed = true
			}
		}
	case 'a':
		for i := range v.vals {
			if r.walk(&v.vals[i], "") {
				changed = true
			}
		}
	case 's':
		if s, ok := r.Text(v.str); ok {
			v.str = s
			changed = true
		}
	}
	return changed
}

func readValue(dec *json.Decoder) (value, error) {
	tok, err := dec.Token()
	if err != nil {
		return value{}, err
	}
	switch t := tok.(type) {
	case json.Delim:
		switch t {
		case '{':
			v := value{kind: 'o'}
			for dec.More() {
				kt, err := dec.Token()
				if err != nil {
					return v, err
				}
				k, _ := kt.(string)
				child, err := readValue(dec)
				if err != nil {
					return v, err
				}
				v.keys = append(v.keys, k)
				v.vals = append(v.vals, child)
			}
			_, err := dec.Token() // '}'
			return v, err
		case '[':
			v := value{kind: 'a'}
			for dec.More() {
				child, err := readValue(dec)
				if err != nil {
					return v, err
				}
				v.vals = append(v.vals, child)
			}
			_, err := dec.Token() // ']'
			return v, err
		}
		return value{}, io.ErrUnexpectedEOF
	case string:
		return value{kind: 's', str: t}, nil
	default:
		return value{kind: 'l', lit: t}, nil
	}
}

func writeValue(b *bytes.Buffer, v value) error {
	enc := func(x any) error {
		e := json.NewEncoder(b)
		e.SetEscapeHTML(false)
		if err := e.Encode(x); err != nil {
			return err
		}
		b.Truncate(b.Len() - 1)
		return nil
	}
	switch v.kind {
	case 'o':
		b.WriteByte('{')
		for i, k := range v.keys {
			if i > 0 {
				b.WriteByte(',')
			}
			if err := enc(k); err != nil {
				return err
			}
			b.WriteByte(':')
			if err := writeValue(b, v.vals[i]); err != nil {
				return err
			}
		}
		b.WriteByte('}')
	case 'a':
		b.WriteByte('[')
		for i, c := range v.vals {
			if i > 0 {
				b.WriteByte(',')
			}
			if err := writeValue(b, c); err != nil {
				return err
			}
		}
		b.WriteByte(']')
	case 's':
		return enc(v.str)
	default:
		return enc(v.lit)
	}
	return nil
}
