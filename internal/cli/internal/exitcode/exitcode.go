// Package exitcode carries explicit process exit codes through cobra command
// execution without making every command know about os.Exit.
package exitcode

import "errors"

// Error wraps an error message with a process exit code.
type Error struct {
	code int
	err  error
	// owned marks a code the command declares as a contract of its own; see
	// [Owned].
	owned bool
}

// New returns an error that should make the CLI exit with code.
func New(code int, err error) error {
	return &Error{code: code, err: err}
}

// Owned returns an error that makes the CLI exit with code even under a
// command tree that narrows every failure to one code. A command whose exit
// statuses are a documented contract of their own returns it, so the surface
// it runs under does not rewrite them. As with [New], the command has already
// reported err, and nothing prints it again.
func Owned(code int, err error) error {
	return &Error{code: code, err: err, owned: true}
}

// IsOwned reports whether the outermost exit code err carries comes from
// [Owned].
func IsOwned(err error) bool {
	exitErr, ok := errors.AsType[*Error](err)
	return ok && exitErr.owned
}

// Error returns the wrapped error text.
func (e *Error) Error() string {
	return e.err.Error()
}

// Unwrap returns the wrapped error.
func (e *Error) Unwrap() error {
	return e.err
}

// Code returns the explicit process exit code carried by err, or fallback when
// err is not an exit-code error.
func Code(err error, fallback int) int {
	if exitErr, ok := errors.AsType[*Error](err); ok {
		return exitErr.code
	}
	return fallback
}
