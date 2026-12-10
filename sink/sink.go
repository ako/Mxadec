// Package sink delivers batches of events to their destinations.
package sink

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ako/mxadec/config"
	"github.com/ako/mxadec/event"
)

// Sink delivers events. Send returns nil only once the destination has
// acknowledged every event it did not reject.
type Sink interface {
	Name() string
	// Send delivers a batch. A nil error with a non-empty Rejected map means
	// the destination stored all other events and refused those ids.
	Send(ctx context.Context, evs []*event.Event) (Rejected map[string]string, err error)
	Close() error
}

// Error classifies a failed Send.
type Error struct {
	// Permanent means retrying the same batch will fail the same way (4xx).
	Permanent bool
	// RetryAfter is a hint from the destination, if any.
	RetryAfter time.Duration
	Err        error
}

func (e *Error) Error() string { return e.Err.Error() }
func (e *Error) Unwrap() error { return e.Err }

// IsPermanent reports whether err is a permanent delivery error.
func IsPermanent(err error) bool {
	var se *Error
	return errors.As(err, &se) && se.Permanent
}

// RetryAfter returns the destination's retry hint, or 0.
func RetryAfter(err error) time.Duration {
	var se *Error
	if errors.As(err, &se) {
		return se.RetryAfter
	}
	return 0
}

// New builds the sink described by cfg.
func New(cfg *config.Config, s *config.Sink, userAgent string) (Sink, error) {
	switch s.Kind {
	case "file":
		return NewFile(s.Name, cfg.Abs(s.Path), s.Format), nil
	case "http":
		return NewHTTP(s, userAgent)
	case "kafka":
		return nil, fmt.Errorf("sink %q: the kafka sink is planned for phase 4 and not available yet", s.Name)
	}
	return nil, fmt.Errorf("sink %q: unknown kind %q", s.Name, s.Kind)
}
