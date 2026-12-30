// Package outbox is the local, append-only event store. Producers append
// to it and return; shippers read from it at their own offsets.
//
// The outbox is a directory of JSONL segment files named after the
// sequence number of their first event. Events in a segment have
// consecutive sequence numbers, so an event's position is its adcseq.
package outbox

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ako/mxadec/event"
	"github.com/ako/mxadec/internal/ids"
	"github.com/ako/mxadec/internal/lock"
)

const segExt = ".jsonl"

// Outbox is an open outbox directory.
type Outbox struct {
	Dir             string
	SegmentMaxBytes int64
	// Stream is the outbox's random id, created with the outbox. Sequence
	// numbers are unique and gap-free within one stream; every appended
	// event carries it as adcstream.
	Stream string
}

// Open returns the outbox at dir, creating it if needed.
func Open(dir string, segmentMaxBytes int64) (*Outbox, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if segmentMaxBytes <= 0 {
		segmentMaxBytes = 8 << 20
	}
	stream, err := ids.ReadOrCreate(filepath.Join(dir, "stream"))
	if err != nil {
		return nil, fmt.Errorf("outbox stream id: %w", err)
	}
	return &Outbox{Dir: dir, SegmentMaxBytes: segmentMaxBytes, Stream: stream}, nil
}

// Segment describes one segment file.
type Segment struct {
	Path    string
	First   int64 // seq of its first event
	Last    int64 // seq of its last event; First-1 when empty
	Size    int64
	ModTime time.Time
}

func segName(first int64) string { return fmt.Sprintf("%020d%s", first, segExt) }

// Segments lists segments in order, with Last filled in.
func (o *Outbox) Segments() ([]Segment, error) {
	ents, err := os.ReadDir(o.Dir)
	if err != nil {
		return nil, err
	}
	var segs []Segment
	for _, e := range ents {
		n := e.Name()
		if e.IsDir() || !strings.HasSuffix(n, segExt) {
			continue
		}
		first, err := strconv.ParseInt(strings.TrimSuffix(n, segExt), 10, 64)
		if err != nil {
			continue
		}
		info, err := e.Info()
		if err != nil {
			return nil, err
		}
		segs = append(segs, Segment{Path: filepath.Join(o.Dir, n), First: first, Size: info.Size(), ModTime: info.ModTime()})
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].First < segs[j].First })
	for i := range segs {
		if i+1 < len(segs) {
			segs[i].Last = segs[i+1].First - 1
			continue
		}
		n, err := countLines(segs[i].Path)
		if err != nil {
			return nil, err
		}
		segs[i].Last = segs[i].First + n - 1
	}
	return segs, nil
}

// LastSeq is the seq of the newest event, or 0 when the outbox is empty.
func (o *Outbox) LastSeq() (int64, error) {
	segs, err := o.Segments()
	if err != nil {
		return 0, err
	}
	if len(segs) == 0 {
		return 0, nil
	}
	return segs[len(segs)-1].Last, nil
}

// FirstSeq is the seq of the oldest retained event, or 0 when empty.
func (o *Outbox) FirstSeq() (int64, error) {
	segs, err := o.Segments()
	if err != nil || len(segs) == 0 {
		return 0, err
	}
	for _, s := range segs {
		if s.Last >= s.First {
			return s.First, nil
		}
	}
	return 0, nil
}

func (o *Outbox) lockPath() string { return filepath.Join(o.Dir, ".lock") }

// Append assigns sequence numbers and the stream id to the events and writes them durably:
// the call returns only after the data is fsync'd.
func (o *Outbox) Append(evs ...*event.Event) error {
	if len(evs) == 0 {
		return nil
	}
	l, err := lock.Acquire(o.lockPath())
	if err != nil {
		return err
	}
	defer l.Release()

	segs, err := o.Segments()
	if err != nil {
		return err
	}
	var path string
	var size, last int64
	if len(segs) == 0 {
		last = 0
		path = filepath.Join(o.Dir, segName(1))
	} else {
		s := segs[len(segs)-1]
		if err := repairTail(s.Path); err != nil {
			return err
		}
		// Recount after a possible repair.
		n, err := countLines(s.Path)
		if err != nil {
			return err
		}
		last = s.First + n - 1
		path = s.Path
		if fi, err := os.Stat(s.Path); err == nil {
			size = fi.Size()
		}
		if size >= o.SegmentMaxBytes && n > 0 {
			path = filepath.Join(o.Dir, segName(last+1))
			size = 0
		}
	}

	var buf bytes.Buffer
	for _, e := range evs {
		last++
		e.Seq = last
		e.Stream = o.Stream
		b, err := e.MarshalJSON()
		if err != nil {
			return fmt.Errorf("event %s: %w", e.ID, err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	_, statErr := os.Stat(path)
	created := errors.Is(statErr, os.ErrNotExist)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if created {
		syncDir(o.Dir)
	}
	return nil
}

// Read returns up to max events with seq >= from, in order. max <= 0 means no limit.
func (o *Outbox) Read(from int64, max int) ([]*event.Event, error) {
	var out []*event.Event
	err := o.Scan(from, func(e *event.Event) bool {
		out = append(out, e)
		return max <= 0 || len(out) < max
	})
	return out, err
}

// Scan calls fn for each event with seq >= from until fn returns false.
func (o *Outbox) Scan(from int64, fn func(*event.Event) bool) error {
	if from < 1 {
		from = 1
	}
	segs, err := o.Segments()
	if err != nil {
		return err
	}
	for _, s := range segs {
		if s.Last < from {
			continue
		}
		cont, err := scanSegment(s, from, fn)
		if err != nil {
			return err
		}
		if !cont {
			return nil
		}
	}
	return nil
}

func scanSegment(s Segment, from int64, fn func(*event.Event) bool) (bool, error) {
	f, err := os.Open(s.Path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return true, nil // removed by gc meanwhile
		}
		return false, err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 64<<10)
	seq := s.First
	for {
		line, err := r.ReadBytes('\n')
		if len(line) > 0 && line[len(line)-1] != '\n' {
			// A torn last line from an interrupted append: not an event yet.
			return true, nil
		}
		if len(line) > 0 {
			if seq >= from {
				var e event.Event
				if uerr := json.Unmarshal(line, &e); uerr != nil {
					return false, fmt.Errorf("%s: seq %d: %w", filepath.Base(s.Path), seq, uerr)
				}
				if e.Seq == 0 {
					e.Seq = seq
				}
				if !fn(&e) {
					return false, nil
				}
			}
			seq++
		}
		if err == io.EOF {
			return true, nil
		}
		if err != nil {
			return false, err
		}
	}
}

// GC removes segments whose events are all at or below shipped and whose
// file is older than retain. The newest segment is never removed.
func (o *Outbox) GC(shipped int64, retain time.Duration) (int, error) {
	l, err := lock.Acquire(o.lockPath())
	if err != nil {
		return 0, err
	}
	defer l.Release()
	segs, err := o.Segments()
	if err != nil {
		return 0, err
	}
	n := 0
	cutoff := time.Now().Add(-retain)
	for i, s := range segs {
		if i == len(segs)-1 || s.Last > shipped || s.ModTime.After(cutoff) {
			continue
		}
		if err := os.Remove(s.Path); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

// countLines counts complete lines.
func countLines(path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var n int64
	buf := make([]byte, 64<<10)
	for {
		k, err := f.Read(buf)
		n += int64(bytes.Count(buf[:k], []byte{'\n'}))
		if err == io.EOF {
			return n, nil
		}
		if err != nil {
			return n, err
		}
	}
}

// repairTail truncates a torn final line left by a crash mid-append.
func repairTail(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || fi.Size() == 0 {
		return err
	}
	size := fi.Size()
	one := make([]byte, 1)
	if _, err := f.ReadAt(one, size-1); err != nil {
		return err
	}
	if one[0] == '\n' {
		return nil
	}
	// Walk back to the previous newline.
	const chunk = 64 << 10
	end := size
	for end > 0 {
		start := end - chunk
		if start < 0 {
			start = 0
		}
		b := make([]byte, end-start)
		if _, err := f.ReadAt(b, start); err != nil && err != io.EOF {
			return err
		}
		if i := bytes.LastIndexByte(b, '\n'); i >= 0 {
			return truncate(f, start+int64(i)+1)
		}
		end = start
	}
	return truncate(f, 0)
}

func truncate(f *os.File, n int64) error {
	if err := f.Truncate(n); err != nil {
		return err
	}
	return f.Sync()
}

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		d.Sync()
		d.Close()
	}
}
