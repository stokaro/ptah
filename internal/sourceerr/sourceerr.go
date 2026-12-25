// Package sourceerr classifies a desired-schema source that was never read.
//
// Loading a schema source fails in two ways a caller has to tell apart: the
// source was read and its parser refused the text, which is a finding about
// the schema, or the source was never read at all -- a path that does not
// exist or cannot be read, or an artifact that could not be fetched -- which
// is a failure to perform the check. Wrapping a load error with [Unreadable]
// marks the second without changing the message the operator reads.
package sourceerr

import "errors"

// ErrUnreadable marks a schema source that was never read: a path that does
// not exist or cannot be read, or an artifact that could not be fetched. Test
// for it with [errors.Is] or [IsUnreadable].
var ErrUnreadable = errors.New("schema source could not be read")

// unreadableError marks err as unreadable while keeping its text and cause.
// It unwraps to both the sentinel and err, so errors.Is and errors.As reach
// either.
type unreadableError struct {
	err error
}

func (e *unreadableError) Error() string   { return e.err.Error() }
func (e *unreadableError) Unwrap() []error { return []error{ErrUnreadable, e.err} }

// Unreadable marks err as a source that was never read. A nil error stays nil,
// and an error already marked is returned unchanged.
func Unreadable(err error) error {
	if err == nil || IsUnreadable(err) {
		return err
	}
	return &unreadableError{err: err}
}

// IsUnreadable reports whether err marks a source that was never read.
func IsUnreadable(err error) bool {
	return errors.Is(err, ErrUnreadable)
}
