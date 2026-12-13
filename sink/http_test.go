package sink

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ako/mxadec/config"
	"github.com/ako/mxadec/event"
)

func TestStatusClassification(t *testing.T) {
	for code, permanent := range map[int]bool{
		400: true, 409: true, 413: true, 415: true, 422: true,
		401: false, 403: false, 404: false, 405: false, 408: false, 429: false, 500: false, 503: false,
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(code)
		}))
		h, err := NewHTTP(&config.Sink{Name: "x", URL: srv.URL, TimeoutS: 5}, "ua")
		if err != nil {
			t.Fatal(err)
		}
		_, err = h.Send(context.Background(), []*event.Event{{ID: "a", Source: "adc://s"}})
		if err == nil || IsPermanent(err) != permanent {
			t.Errorf("%d: err %v, permanent %v, want %v", code, err, IsPermanent(err), permanent)
		}
		srv.Close()
	}
}

func TestKeyBySource(t *testing.T) {
	var gotKey string
	var gotLen int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.URL.Query().Get("key")
		var evs []json.RawMessage
		json.NewDecoder(r.Body).Decode(&evs)
		gotLen = len(evs)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()
	h, _ := NewHTTP(&config.Sink{Name: "x", URL: srv.URL + "/events/adc.events?x=1", Key: "source", TimeoutS: 5}, "ua")
	evs := []*event.Event{{ID: "a", Source: "adc://github.com/ako/roosterv2", Time: time.Now()}, {ID: "b", Source: "adc://github.com/ako/roosterv2"}}
	if _, err := h.Send(context.Background(), evs); err != nil {
		t.Fatal(err)
	}
	if gotKey != "adc://github.com/ako/roosterv2" || gotLen != 2 {
		t.Fatalf("key %q, %d events", gotKey, gotLen)
	}
}
