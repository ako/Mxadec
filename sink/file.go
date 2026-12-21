package sink

import (
	"bytes"
	"context"
	"os"
	"path/filepath"

	"github.com/ako/mxadec/event"
)

// File appends events to a JSONL file. In data-only format it writes each
// event's data bytes alone, reproducing the producer's original lines.
type File struct {
	name, path, format string
}

// NewFile returns a file sink.
func NewFile(name, path, format string) *File {
	return &File{name: name, path: path, format: format}
}

// Name implements Sink.
func (f *File) Name() string { return f.name }

// Path is the file written to.
func (f *File) Path() string { return f.path }

// DataOnly reports whether the sink writes payloads without the envelope.
func (f *File) DataOnly() bool { return f.format == "data-only" }

// Send implements Sink.
func (f *File) Send(_ context.Context, evs []*event.Event) (map[string]string, error) {
	var buf bytes.Buffer
	for _, e := range evs {
		var b []byte
		if f.DataOnly() {
			b = bytes.TrimSpace(e.Data)
			if bytes.ContainsAny(b, "\r\n") {
				var c bytes.Buffer
				if err := jsonCompact(&c, b); err == nil {
					b = c.Bytes()
				}
			}
		} else {
			var err error
			if b, err = e.MarshalJSON(); err != nil {
				return nil, &Error{Permanent: true, Err: err}
			}
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	if err := os.MkdirAll(filepath.Dir(f.path), 0o755); err != nil {
		return nil, &Error{Err: err}
	}
	fh, err := os.OpenFile(f.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, &Error{Err: err}
	}
	if _, err := fh.Write(buf.Bytes()); err != nil {
		fh.Close()
		return nil, &Error{Err: err}
	}
	if err := fh.Sync(); err != nil {
		fh.Close()
		return nil, &Error{Err: err}
	}
	return nil, fh.Close()
}

// Close implements Sink.
func (f *File) Close() error { return nil }
