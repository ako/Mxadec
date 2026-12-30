package ship

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ako/mxadec/config"
	"github.com/ako/mxadec/event"
	"github.com/ako/mxadec/outbox"
	"github.com/ako/mxadec/receiver"
	"github.com/ako/mxadec/sink"
)

func setup(t *testing.T, sinks ...config.Sink) (*config.Config, *outbox.Outbox) {
	t.Helper()
	t.Setenv("ADC_SINKS", "")
	dir := t.TempDir()
	cfg := &config.Config{Root: dir, Sinks: sinks}
	cfg.Project.Source = "adc://test/project"
	cfg.Project.Classification = "internal"
	cfg.Outbox = config.Outbox{Path: ".adc/outbox", RetainDays: 30}
	for i := range cfg.Sinks {
		if cfg.Sinks[i].MaxClassification == "" {
			cfg.Sinks[i].MaxClassification = "internal"
		}
		if cfg.Sinks[i].Kind == "http" && cfg.Sinks[i].TimeoutS == 0 {
			cfg.Sinks[i].TimeoutS = 5
		}
		if cfg.Sinks[i].Format == "" {
			cfg.Sinks[i].Format = "envelope"
		}
	}
	ob, err := outbox.Open(cfg.OutboxDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	return cfg, ob
}

func emit(t *testing.T, ob *outbox.Outbox, n int, typ string) []*event.Event {
	t.Helper()
	var evs []*event.Event
	for i := 0; i < n; i++ {
		evs = append(evs, &event.Event{SpecVersion: "1.0", ID: event.NewULID(time.Now()).String(),
			Source: "adc://test/project", Type: event.QualifyType(typ), Time: time.Now().UTC(),
			Data: json.RawMessage(fmt.Sprintf(`{"n": %d}`, i))})
	}
	if err := ob.Append(evs...); err != nil {
		t.Fatal(err)
	}
	return evs
}

func shipper(cfg *config.Config, ob *outbox.Outbox) *Shipper {
	return &Shipper{Cfg: cfg, Outbox: ob, UserAgent: "adc/test"}
}

func readLines(t *testing.T, p string) []string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimRight(string(b), "\n"), "\n")
}

func TestFileSinkDataOnly(t *testing.T) {
	cfg, ob := setup(t, config.Sink{Name: "log", Kind: "file", Path: "out.jsonl", Format: "data-only"})
	emit(t, ob, 3, "fact.added")
	res, err := shipper(cfg, ob).Once(context.Background(), "")
	if err != nil || res[0].Err != nil || res[0].Shipped != 3 {
		t.Fatalf("%+v %v", res, err)
	}
	lines := readLines(t, filepath.Join(cfg.Root, "out.jsonl"))
	if len(lines) != 3 || lines[2] != `{"n": 2}` {
		t.Fatalf("%q", lines)
	}
	// Nothing new: nothing shipped.
	res, _ = shipper(cfg, ob).Once(context.Background(), "")
	if res[0].Shipped != 0 {
		t.Fatal("shipped twice")
	}
}

func TestFiltersByTypeAndClassification(t *testing.T) {
	cfg, ob := setup(t,
		config.Sink{Name: "facts", Kind: "file", Path: "facts.jsonl", Types: []string{"fact.*"}},
		config.Sink{Name: "public", Kind: "file", Path: "public.jsonl", MaxClassification: "public"},
	)
	emit(t, ob, 2, "fact.added")
	emit(t, ob, 1, "gate.passed")
	res, err := shipper(cfg, ob).Once(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if res[0].Shipped != 2 || res[0].Skipped != 1 {
		t.Fatalf("facts: %+v", res[0])
	}
	if res[1].Shipped != 0 || res[1].Skipped != 3 {
		t.Fatalf("public: %+v", res[1])
	}
	st, _ := LoadSinkState(cfg, &cfg.Sinks[1])
	if st.Offset != 3 {
		t.Fatalf("filtered events must still advance the offset, got %d", st.Offset)
	}
}

func TestHTTPBatchingAuthAndSignature(t *testing.T) {
	t.Setenv("ADC_TEST_TOKEN", "tok123")
	t.Setenv("ADC_TEST_HMAC", "k3y")
	out := filepath.Join(t.TempDir(), "lake.jsonl")
	rcv, _ := receiver.New(out)
	rcv.Token, rcv.HMACKey = "tok123", []byte("k3y")
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if ct := r.Header.Get("Content-Type"); ct != sink.BatchContentType {
			t.Errorf("content type %q", ct)
		}
		rcv.ServeHTTP(w, r)
	}))
	defer srv.Close()
	cfg, ob := setup(t, config.Sink{Name: "lake", Kind: "http", URL: srv.URL, Batch: 10, Auth: "env:ADC_TEST_TOKEN", HMAC: "env:ADC_TEST_HMAC"})
	emit(t, ob, 25, "fact.added")
	res, err := shipper(cfg, ob).Once(context.Background(), "")
	if err != nil || res[0].Err != nil || res[0].Shipped != 25 {
		t.Fatalf("%+v %v", res, err)
	}
	if calls.Load() != 3 {
		t.Fatalf("expected 3 batches, got %d", calls.Load())
	}
	if rcv.Seen() != 25 {
		t.Fatalf("receiver holds %d", rcv.Seen())
	}

	// A wrong key is refused as permanent, not stored.
	t.Setenv("ADC_TEST_HMAC", "wrong")
	emit(t, ob, 1, "fact.added")
	res, _ = shipper(cfg, ob).Once(context.Background(), "")
	if res[0].Err == nil || !strings.Contains(res[0].Err.Error(), "signature") {
		t.Fatalf("expected signature failure, got %+v", res[0])
	}
}

func TestPlainHTTPRefusedExceptLoopback(t *testing.T) {
	_, err := sink.NewHTTP(&config.Sink{Name: "x", Kind: "http", URL: "http://events.example.org/v1"}, "ua")
	if err == nil {
		t.Fatal("plain http accepted")
	}
	if _, err := sink.NewHTTP(&config.Sink{Name: "x", Kind: "http", URL: "http://127.0.0.1:9/v1"}, "ua"); err != nil {
		t.Fatal(err)
	}
}

func TestBackpressureRetryAfter(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			w.Header().Set("Retry-After", "120")
			http.Error(w, "slow down", http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	cfg, ob := setup(t, config.Sink{Name: "lake", Kind: "http", URL: srv.URL, Batch: 5})
	emit(t, ob, 3, "fact.added")
	res, _ := shipper(cfg, ob).Once(context.Background(), "")
	if res[0].Err == nil || res[0].Fatal {
		t.Fatalf("%+v", res[0])
	}
	st, _ := LoadState(cfg.StateDir(), "lake")
	if st.Offset != 0 || time.Until(st.NextAttempt) < 100*time.Second {
		t.Fatalf("offset %d next %v", st.Offset, st.NextAttempt)
	}
	fail.Store(false)
	res, _ = shipper(cfg, ob).Once(context.Background(), "")
	if res[0].Err != nil || res[0].Shipped != 3 {
		t.Fatalf("%+v", res[0])
	}
	st, _ = LoadState(cfg.StateDir(), "lake")
	if st.Failures != 0 || !st.NextAttempt.IsZero() {
		t.Fatalf("state not reset: %+v", st)
	}
}

func TestPoisonEventGoesToDeadLetterAfterThreeRejects(t *testing.T) {
	var poison atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var evs []json.RawMessage
		json.NewDecoder(r.Body).Decode(&evs)
		for _, raw := range evs {
			var e event.Event
			json.Unmarshal(raw, &e)
			if e.ID == poison.Load() {
				http.Error(w, "unprocessable", http.StatusUnprocessableEntity)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	cfg, ob := setup(t, config.Sink{Name: "lake", Kind: "http", URL: srv.URL, Batch: 10})
	evs := emit(t, ob, 5, "fact.added")
	poison.Store(evs[2].ID)
	s := shipper(cfg, ob)
	for i := 1; i <= 2; i++ {
		res, _ := s.Once(context.Background(), "")
		if res[0].Err == nil || !strings.Contains(res[0].Err.Error(), fmt.Sprintf("(%d of 3)", i)) {
			t.Fatalf("attempt %d: %+v", i, res[0])
		}
		st, _ := LoadState(cfg.StateDir(), "lake")
		if st.Offset != 2 {
			t.Fatalf("offset should stop before the poison event, got %d", st.Offset)
		}
	}
	res, _ := s.Once(context.Background(), "")
	if res[0].Err != nil || res[0].Dead != 1 {
		t.Fatalf("third attempt: %+v", res[0])
	}
	st, _ := LoadState(cfg.StateDir(), "lake")
	if st.Offset != 5 || st.Dead != 1 || len(st.Rejects) != 0 {
		t.Fatalf("%+v", st)
	}
	lines := readLines(t, filepath.Join(cfg.DeadDir(), "lake.jsonl"))
	if len(lines) != 1 || !strings.Contains(lines[0], evs[2].ID) {
		t.Fatalf("%q", lines)
	}
}

func Test207RejectsSomeIDs(t *testing.T) {
	var reject atomic.Value
	reject.Store("")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if id := reject.Load().(string); id != "" {
			w.WriteHeader(http.StatusMultiStatus)
			fmt.Fprintf(w, `{"stored":[],"rejected":[{"id":%q,"reason":"bad schema"}]}`, id)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	cfg, ob := setup(t, config.Sink{Name: "lake", Kind: "http", URL: srv.URL})
	evs := emit(t, ob, 4, "fact.added")
	reject.Store(evs[1].ID)
	res, _ := shipper(cfg, ob).Once(context.Background(), "")
	if res[0].Err == nil || !strings.Contains(res[0].Err.Error(), "bad schema") || res[0].Shipped != 1 {
		t.Fatalf("%+v", res[0])
	}
	reject.Store("")
	res, _ = shipper(cfg, ob).Once(context.Background(), "")
	if res[0].Err != nil || res[0].Shipped != 3 {
		t.Fatalf("%+v", res[0])
	}
}

func TestSlowSinkDoesNotBlockOthers(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "down", http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	cfg, ob := setup(t,
		config.Sink{Name: "lake", Kind: "http", URL: srv.URL},
		config.Sink{Name: "log", Kind: "file", Path: "log.jsonl"},
	)
	emit(t, ob, 4, "fact.added")
	res, _ := shipper(cfg, ob).Once(context.Background(), "")
	if res[0].Err == nil || res[1].Err != nil || res[1].Shipped != 4 {
		t.Fatalf("%+v", res)
	}
}

func TestKafkaNotYetAvailableIsFatal(t *testing.T) {
	cfg, ob := setup(t, config.Sink{Name: "k", Kind: "kafka", Brokers: []string{"b:9092"}, Topic: "t"})
	emit(t, ob, 1, "fact.added")
	res, _ := shipper(cfg, ob).Once(context.Background(), "")
	if res[0].Err == nil || !res[0].Fatal {
		t.Fatalf("%+v", res[0])
	}
}

func TestShipLockExcludesSecondShipper(t *testing.T) {
	cfg, ob := setup(t, config.Sink{Name: "log", Kind: "file", Path: "log.jsonl"})
	l, err := TakeLock(cfg, true)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Release()
	if _, err := shipper(cfg, ob).Once(context.Background(), ""); err != ErrBusy {
		t.Fatalf("expected ErrBusy, got %v", err)
	}
}

// A shipper in one worktree serving the clone's remote sinks does not
// stop another worktree from shipping its own file sinks.
func TestBusyCloneLockStillShipsWorktreeSinks(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()
	cfg, ob := setup(t,
		config.Sink{Name: "lake", Kind: "http", URL: srv.URL},
		config.Sink{Name: "log", Kind: "file", Path: "log.jsonl"},
	)
	emit(t, ob, 2, "fact.added")
	l, err := TakeLock(cfg, false)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Release()
	res, err := shipper(cfg, ob).Once(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]Result{}
	for _, r := range res {
		byName[r.Sink] = r
	}
	if !byName["lake"].Busy || byName["log"].Shipped != 2 {
		t.Fatalf("%+v", res)
	}
}

func TestReplay(t *testing.T) {
	cfg, ob := setup(t, config.Sink{Name: "log", Kind: "file", Path: "log.jsonl"})
	evs := emit(t, ob, 5, "fact.added")
	shipper(cfg, ob).Once(context.Background(), "")
	seq, err := Replay(cfg, ob, "log", evs[3].ID)
	if err != nil || seq != 4 {
		t.Fatalf("%d %v", seq, err)
	}
	res, _ := shipper(cfg, ob).Once(context.Background(), "")
	if res[0].Shipped != 2 {
		t.Fatalf("%+v", res[0])
	}
	if seq, _ := Replay(cfg, ob, "log", "start"); seq != 1 {
		t.Fatal(seq)
	}
	if seq, _ := Replay(cfg, ob, "log", "seq:3"); seq != 3 {
		t.Fatal(seq)
	}
	if _, err := Replay(cfg, ob, "log", "2999-01-01T00:00:00Z"); err == nil {
		t.Fatal("future time matched")
	}
}

// TestReceiverKilledMidRun is phase 2's exit check: the receiver dies part
// way through and comes back; every event arrives exactly once in the lake.
func TestReceiverKilledMidRun(t *testing.T) {
	out := filepath.Join(t.TempDir(), "lake.jsonl")
	var mu sync.Mutex
	var rcv *receiver.Receiver
	start := func() {
		mu.Lock()
		defer mu.Unlock()
		r, err := receiver.New(out) // a restart reloads stored ids from disk
		if err != nil {
			t.Fatal(err)
		}
		rcv = r
	}
	start()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		mu.Lock()
		cur := rcv
		mu.Unlock()
		switch {
		case n == 3:
			// Stores the batch but dies before answering: the sender must
			// resend, and the receiver must drop the duplicates.
			cur.ServeHTTP(httptest.NewRecorder(), r)
			hj, _ := w.(http.Hijacker)
			c, _, _ := hj.Hijack()
			c.Close()
			return
		case n >= 4 && n <= 6:
			http.Error(w, "restarting", http.StatusServiceUnavailable)
			if n == 6 {
				start()
			}
			return
		}
		cur.ServeHTTP(w, r)
	}))
	defer srv.Close()

	cfg, ob := setup(t, config.Sink{Name: "lake", Kind: "http", URL: srv.URL, Batch: 7})
	evs := emit(t, ob, 50, "fact.added")
	s := shipper(cfg, ob)
	for i := 0; i < 10; i++ {
		res, err := s.Once(context.Background(), "")
		if err != nil {
			t.Fatal(err)
		}
		if res[0].Err == nil {
			break
		}
	}
	st, _ := LoadState(cfg.StateDir(), "lake")
	if st.Offset != 50 {
		t.Fatalf("offset %d, last error %s", st.Offset, st.LastError)
	}
	f, _ := os.Open(out)
	defer f.Close()
	got := map[string]int{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var e event.Event
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			t.Fatal(err)
		}
		got[e.ID]++
	}
	for _, e := range evs {
		if got[e.ID] != 1 {
			t.Fatalf("event %s stored %d times", e.ID, got[e.ID])
		}
	}
	if len(got) != 50 {
		t.Fatalf("lake holds %d events", len(got))
	}
}

func TestBackoff(t *testing.T) {
	if Backoff(0) != 0 {
		t.Fatal("zero")
	}
	if d := Backoff(1); d < 800*time.Millisecond || d > 1200*time.Millisecond {
		t.Fatal(d)
	}
	if d := Backoff(40); d > time.Duration(float64(MaxBackoff)*1.2) {
		t.Fatal(d)
	}
}
