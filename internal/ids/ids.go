// Package ids creates the random ids adc keeps on disk.
package ids

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// NewID returns a random 16-character hex id.
func NewID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("adc: crypto/rand failed: " + err.Error())
	}
	return hex.EncodeToString(b[:])
}

// ReadOrCreate returns the id stored at p, creating it atomically if
// missing so concurrent callers agree on one id.
func ReadOrCreate(p string) (string, error) {
	for i := 0; i < 3; i++ {
		if b, err := os.ReadFile(p); err == nil {
			if id := strings.TrimSpace(string(b)); id != "" {
				return id, nil
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return "", err
		}
		tmp := p + "." + NewID() + ".tmp"
		if err := os.WriteFile(tmp, []byte(NewID()+"\n"), 0o644); err != nil {
			return "", err
		}
		// Link fails if another process created the file first.
		err := os.Link(tmp, p)
		os.Remove(tmp)
		if err == nil || errors.Is(err, os.ErrExist) {
			continue // read whichever id won
		}
		// No hard links on this file system: create exclusively instead.
		f, cerr := os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if errors.Is(cerr, os.ErrExist) {
			time.Sleep(10 * time.Millisecond) // let the winner finish writing
			continue
		}
		if cerr != nil {
			return "", err
		}
		_, werr := f.WriteString(NewID() + "\n")
		if cerr := f.Close(); werr == nil {
			werr = cerr
		}
		if werr != nil {
			return "", werr
		}
	}
	return "", errors.New("could not create " + p)
}
