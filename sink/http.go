package sink

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ako/mxadec/config"
	"github.com/ako/mxadec/event"
)

// BatchContentType is the CloudEvents JSON batch media type.
const BatchContentType = "application/cloudevents-batch+json"

// SignatureHeader carries the optional HMAC-SHA256 of the request body.
const SignatureHeader = "X-Adc-Signature"

// HTTP POSTs batches of events as a CloudEvents JSON batch.
//
// The receiver answers 2xx when it stored every event, or 207 with a body
// naming the ids it rejected:
//
//	{"rejected": [{"id": "01J…", "reason": "unknown dataschema"}]}
//
// A plain array of id strings is accepted too. Only 400, 409, 413, 415
// and 422 count against the events in the batch. Every other failure is
// retried with backoff: 401, 403, 404 and the like mean the sink is
// misconfigured, not that the events are bad, so they never dead-letter.
type HTTP struct {
	name    string
	url     string
	keyBy   string // "source": send ?key=<event source>
	authEnv string
	hmacEnv string
	ua      string
	client  *http.Client
}

// NewHTTP returns an HTTP sink. Plain http is refused except for loopback
// hosts or when allow_http is set.
func NewHTTP(s *config.Sink, userAgent string) (*HTTP, error) {
	u, err := url.Parse(s.URL)
	if err != nil {
		return nil, fmt.Errorf("sink %q: %w", s.Name, err)
	}
	switch u.Scheme {
	case "https":
	case "http":
		if !s.AllowHTTP && !isLoopback(u.Hostname()) {
			return nil, fmt.Errorf("sink %q: refusing plain http to %s; use https", s.Name, u.Host)
		}
	default:
		return nil, fmt.Errorf("sink %q: unsupported url scheme %q", s.Name, u.Scheme)
	}
	return &HTTP{
		name:    s.Name,
		url:     s.URL,
		keyBy:   s.Key,
		authEnv: strings.TrimPrefix(s.Auth, "env:"),
		hmacEnv: strings.TrimPrefix(s.HMAC, "env:"),
		ua:      userAgent,
		client:  &http.Client{Timeout: time.Duration(s.TimeoutS) * time.Second},
	}, nil
}

func isLoopback(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// Name implements Sink.
func (h *HTTP) Name() string { return h.name }

// Close implements Sink.
func (h *HTTP) Close() error { h.client.CloseIdleConnections(); return nil }

// EncodeBatch renders events as a JSON array, keeping each event's bytes.
func EncodeBatch(evs []*event.Event) ([]byte, error) {
	var b bytes.Buffer
	b.WriteByte('[')
	for i, e := range evs {
		if i > 0 {
			b.WriteByte(',')
		}
		j, err := e.MarshalJSON()
		if err != nil {
			return nil, err
		}
		b.Write(j)
	}
	b.WriteByte(']')
	return b.Bytes(), nil
}

// Sign returns the signature header value for body.
func Sign(key, body []byte) string {
	m := hmac.New(sha256.New, key)
	m.Write(body)
	return "sha256=" + hex.EncodeToString(m.Sum(nil))
}

// Send implements Sink.
func (h *HTTP) Send(ctx context.Context, evs []*event.Event) (map[string]string, error) {
	body, err := EncodeBatch(evs)
	if err != nil {
		return nil, &Error{Permanent: true, Err: err}
	}
	target := h.url
	if h.keyBy == "source" && len(evs) > 0 {
		// One key per batch: an outbox holds one source, so this keeps a
		// project's events on one partition, in order.
		u, err := url.Parse(h.url)
		if err != nil {
			return nil, &Error{Err: err}
		}
		q := u.Query()
		q.Set("key", evs[0].Source)
		u.RawQuery = q.Encode()
		target = u.String()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return nil, &Error{Permanent: true, Err: err}
	}
	req.Header.Set("Content-Type", BatchContentType)
	req.Header.Set("User-Agent", h.ua)
	if h.authEnv != "" {
		tok := os.Getenv(h.authEnv)
		if tok == "" {
			return nil, &Error{Err: fmt.Errorf("environment variable %s is empty", h.authEnv)}
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if h.hmacEnv != "" {
		key := os.Getenv(h.hmacEnv)
		if key == "" {
			return nil, &Error{Err: fmt.Errorf("environment variable %s is empty", h.hmacEnv)}
		}
		req.Header.Set(SignatureHeader, Sign([]byte(key), body))
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return nil, &Error{Err: err}
	}
	defer resp.Body.Close()
	rb, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))

	switch {
	case resp.StatusCode == http.StatusMultiStatus:
		rej, err := parseRejected(rb)
		if err != nil {
			return nil, &Error{Err: fmt.Errorf("207 response: %w", err)}
		}
		return rej, nil
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return nil, nil
	}
	msg := fmt.Errorf("%s: %s", resp.Status, snippet(rb))
	retry := retryAfter(resp.Header.Get("Retry-After"))
	return nil, &Error{Permanent: permanentStatus(resp.StatusCode), RetryAfter: retry, Err: msg}
}

// permanentStatus reports whether a status says the events themselves
// were refused, so retrying them unchanged cannot succeed.
func permanentStatus(code int) bool {
	switch code {
	case http.StatusBadRequest, http.StatusConflict, http.StatusRequestEntityTooLarge,
		http.StatusUnsupportedMediaType, http.StatusUnprocessableEntity:
		return true
	}
	return false
}

func parseRejected(b []byte) (map[string]string, error) {
	out := map[string]string{}
	b = bytes.TrimSpace(b)
	if len(b) == 0 {
		return out, nil
	}
	var obj struct {
		Rejected json.RawMessage `json:"rejected"`
	}
	list := b
	if b[0] == '{' {
		if err := json.Unmarshal(b, &obj); err != nil {
			return nil, err
		}
		list = obj.Rejected
		if len(list) == 0 {
			return out, nil
		}
	}
	var items []json.RawMessage
	if err := json.Unmarshal(list, &items); err != nil {
		return nil, err
	}
	for _, it := range items {
		var id string
		if json.Unmarshal(it, &id) == nil {
			out[id] = "rejected by receiver"
			continue
		}
		var r struct{ ID, Reason string }
		if err := json.Unmarshal(it, &r); err != nil {
			return nil, err
		}
		if r.Reason == "" {
			r.Reason = "rejected by receiver"
		}
		out[r.ID] = r.Reason
	}
	return out, nil
}

func retryAfter(v string) time.Duration {
	if v == "" {
		return 0
	}
	if s, err := strconv.Atoi(v); err == nil && s >= 0 {
		return time.Duration(s) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

func snippet(b []byte) string {
	s := strings.TrimSpace(string(b))
	if len(s) > 200 {
		s = s[:200] + "…"
	}
	if s == "" {
		return "(empty body)"
	}
	return s
}
