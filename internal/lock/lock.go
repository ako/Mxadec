// Package lock provides advisory file locks between adc processes.
package lock

import (
	"errors"
	"os"
	"path/filepath"
)

// ErrHeld is returned by TryLock when another process holds the lock.
var ErrHeld = errors.New("lock held by another process")

// Lock is a held file lock.
type Lock struct{ f *os.File }

// Acquire blocks until it holds an exclusive lock on path.
func Acquire(path string) (*Lock, error) { return open(path, true) }

// TryLock takes the lock without waiting, or returns ErrHeld.
func TryLock(path string) (*Lock, error) { return open(path, false) }

func open(path string, wait bool) (*Lock, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := flock(f, wait); err != nil {
		f.Close()
		return nil, err
	}
	return &Lock{f: f}, nil
}

// Release frees the lock.
func (l *Lock) Release() error {
	if l == nil || l.f == nil {
		return nil
	}
	funlock(l.f)
	err := l.f.Close()
	l.f = nil
	return err
}
