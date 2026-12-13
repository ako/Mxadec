package outbox

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ako/mxadec/event"
)

func ev(i int) *event.Event {
	return &event.Event{SpecVersion: "1.0", ID: event.NewULID(time.Now()).String(), Source: "adc://t",
		Type: "dev.adc.test", Data: json.RawMessage(fmt.Sprintf(`{"i": %d}`, i))}
}

func TestAppendReadRotate(t *testing.T) {
	o, err := Open(t.TempDir(), 300) // tiny segments to force rotation
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 20; i++ {
		if err := o.Append(ev(i)); err != nil {
			t.Fatal(err)
		}
	}
	segs, _ := o.Segments()
	if len(segs) < 3 {
		t.Fatalf("expected rotation, got %d segments", len(segs))
	}
	last, _ := o.LastSeq()
	if last != 20 {
		t.Fatalf("last %d", last)
	}
	got, err := o.Read(7, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 5 || got[0].Seq != 7 || got[4].Seq != 11 {
		t.Fatalf("read: %d events starting %d", len(got), got[0].Seq)
	}
	if string(got[0].Data) != `{"i": 7}` {
		t.Fatalf("data %s", got[0].Data)
	}
}

func TestTornTailIsRepaired(t *testing.T) {
	o, _ := Open(t.TempDir(), 0)
	o.Append(ev(1), ev(2))
	segs, _ := o.Segments()
	f, _ := os.OpenFile(segs[0].Path, os.O_APPEND|os.O_WRONLY, 0)
	f.WriteString(`{"specversion":"1.0","id":"torn`)
	f.Close()
	evs, err := o.Read(1, 0)
	if err != nil || len(evs) != 2 {
		t.Fatalf("read with torn tail: %d %v", len(evs), err)
	}
	if err := o.Append(ev(3)); err != nil {
		t.Fatal(err)
	}
	evs, err = o.Read(1, 0)
	if err != nil || len(evs) != 3 || evs[2].Seq != 3 {
		t.Fatalf("after repair: %d %v", len(evs), err)
	}
}

func TestConcurrentAppend(t *testing.T) {
	o, _ := Open(t.TempDir(), 1000)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				if err := o.Append(ev(g*100 + i)); err != nil {
					t.Error(err)
				}
			}
		}(g)
	}
	wg.Wait()
	evs, err := o.Read(1, 0)
	if err != nil || len(evs) != 200 {
		t.Fatalf("%d %v", len(evs), err)
	}
	for i, e := range evs {
		if e.Seq != int64(i+1) {
			t.Fatalf("seq gap at %d: %d", i, e.Seq)
		}
	}
}

func TestGC(t *testing.T) {
	o, _ := Open(t.TempDir(), 200)
	for i := 0; i < 12; i++ {
		o.Append(ev(i))
	}
	segs, _ := o.Segments()
	old := time.Now().Add(-48 * time.Hour)
	for _, s := range segs {
		os.Chtimes(s.Path, old, old)
	}
	n, err := o.GC(segs[1].Last, 24*time.Hour)
	if err != nil || n != 2 {
		t.Fatalf("gc removed %d %v", n, err)
	}
	first, _ := o.FirstSeq()
	if first != segs[2].First {
		t.Fatalf("first %d want %d", first, segs[2].First)
	}
	last, _ := o.LastSeq()
	if last != 12 {
		t.Fatalf("last after gc %d", last)
	}
}
