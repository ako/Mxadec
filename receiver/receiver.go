// Package receiver is a reference HTTP receiver for the adc HTTP sink. It
// checks auth and the optional HMAC signature, validates each event, drops
// ids it has already stored, and appends the rest to a JSONL file that a
// lake (such as duckgraphlake) can read.
package receiver

import (
	"bufio"
	"bytes"
	"crypto/hmac"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"strings"
	"sync"

	"github.com/ako/mxadec/event"
	"github.com/ako/mxadec/sink"
)

// MaxBody caps a request body.
const MaxBody = 32 << 20

// Receiver stores events from adc HTTP sinks.
type Receiver struct {
	Out     string // JSONL file events are appended to
	Token   string // expected bearer token; empty disables the check
	HMACKey []byte // expected signing key; empty disables the check

	mu   sync.Mutex
	seen map[string]bool
}

// Response is the receiver's answer: 200 when every event was stored (or
// had been before), 207 when some were rejected.
type Response struct {
	Stored   []string   `json:"stored"`
	Rejected []Rejected `json:"rejected,omitempty"`
}

// Rejected names a refused event.
type Rejected struct {
	ID     string `json:"id"`
	Reason string `json:"reason"`
}

// New returns a receiver writing to out, loading the ids already there.
func New(out string) (*Receiver, error) {
	r := &Receiver{Out: out, seen: map[string]bool{}}
	f, err := os.Open(out)
	if errors.Is(err, os.ErrNotExist) {
		return r, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	br := bufio.NewReaderSize(f, 1<<20)
	for {
		line, rerr := br.ReadBytes('\n')
		var probe struct{ ID string }
		if len(bytes.TrimSpace(line)) > 0 && json.Unmarshal(line, &probe) == nil && probe.ID != "" {
			r.seen[probe.ID] = true
		}
		if rerr == io.EOF {
			return r, nil
		}
		if rerr != nil {
			return nil, rerr
		}
	}
}

// Seen reports how many distinct ids the receiver holds.
func (r *Receiver) Seen() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.seen)
}

func (r *Receiver) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost && req.Method != http.MethodGet {
		w.Header().Set("Allow", "GET, POST")
		http.Error(w, "GET or POST only", http.StatusMethodNotAllowed)
		return
	}
	if r.Token != "" {
		got := strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer ")
		if subtle.ConstantTimeCompare([]byte(got), []byte(r.Token)) != 1 {
			http.Error(w, "bad or missing bearer token", http.StatusUnauthorized)
			return
		}
	}
	if req.Method == http.MethodGet {
		r.serveRead(w, req)
		return
	}
	body, err := io.ReadAll(io.LimitReader(req.Body, MaxBody+1))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if len(body) > MaxBody {
		http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
		return
	}
	if len(r.HMACKey) > 0 {
		want := sink.Sign(r.HMACKey, body)
		if !hmac.Equal([]byte(req.Header.Get(sink.SignatureHeader)), []byte(want)) {
			http.Error(w, "bad or missing signature", http.StatusUnauthorized)
			return
		}
	}

	var raws []json.RawMessage
	ct := req.Header.Get("Content-Type")
	switch {
	case strings.HasPrefix(ct, "application/cloudevents+json"):
		raws = []json.RawMessage{body}
	default:
		if err := json.Unmarshal(body, &raws); err != nil {
			http.Error(w, "body must be a JSON array of events: "+err.Error(), http.StatusBadRequest)
			return
		}
	}

	resp := Response{Stored: []string{}}
	var buf bytes.Buffer
	var fresh []string
	r.mu.Lock()
	defer r.mu.Unlock()
	batch := map[string]bool{}
	for i, raw := range raws {
		var e event.Event
		if err := json.Unmarshal(raw, &e); err != nil {
			resp.Rejected = append(resp.Rejected, Rejected{ID: fmt.Sprintf("#%d", i), Reason: err.Error()})
			continue
		}
		if ps := event.Validate(&e); event.HasErrors(ps) {
			resp.Rejected = append(resp.Rejected, Rejected{ID: e.ID, Reason: fmt.Sprint(ps)})
			continue
		}
		resp.Stored = append(resp.Stored, e.ID)
		if r.seen[e.ID] || batch[e.ID] {
			continue // duplicate: acknowledge, do not store twice
		}
		batch[e.ID] = true
		b, _ := e.MarshalJSON()
		buf.Write(b)
		buf.WriteByte('\n')
		fresh = append(fresh, e.ID)
	}
	if buf.Len() > 0 {
		if err := appendSync(r.Out, buf.Bytes()); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		for _, id := range fresh {
			r.seen[id] = true
		}
	}
	w.Header().Set("Content-Type", "application/json")
	if len(resp.Rejected) > 0 {
		w.WriteHeader(http.StatusMultiStatus)
	}
	json.NewEncoder(w).Encode(resp)
}

// serveRead answers GET ?source=S&type=GLOB...: the stored events of
// that source whose type matches a glob (short or qualified), as a
// CloudEvents batch. adc fact sync reads fact history this way.
func (r *Receiver) serveRead(w http.ResponseWriter, req *http.Request) {
	src := req.URL.Query().Get("source")
	if src == "" {
		http.Error(w, "source is required", http.StatusBadRequest)
		return
	}
	globs := req.URL.Query()["type"]
	r.mu.Lock()
	raw, err := os.ReadFile(r.Out)
	r.mu.Unlock()
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	var buf bytes.Buffer
	buf.WriteByte('[')
	n := 0
	for _, line := range bytes.Split(raw, []byte("\n")) {
		var e event.Event
		if len(bytes.TrimSpace(line)) == 0 || json.Unmarshal(line, &e) != nil || e.Source != src {
			continue
		}
		if len(globs) > 0 && !matchAny(globs, e.Type) {
			continue
		}
		if n > 0 {
			buf.WriteByte(',')
		}
		buf.Write(bytes.TrimSpace(line))
		n++
	}
	buf.WriteByte(']')
	w.Header().Set("Content-Type", sink.BatchContentType)
	w.Write(buf.Bytes())
}

func matchAny(globs []string, typ string) bool {
	for _, g := range globs {
		if ok, _ := path.Match(g, typ); ok {
			return true
		}
		if ok, _ := path.Match(g, event.ShortType(typ)); ok {
			return true
		}
	}
	return false
}

func appendSync(path string, b []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
