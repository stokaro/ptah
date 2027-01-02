// Package docrefusal gives the refusals of the YAML and HCL schema readers
// the typed form [ptaherr.ParseError] describes, and keeps their text.
//
// The two readers write the position of a mistake in the middle of a
// sentence, as `parse HCL schema at a.hcl:1,1-6: unsupported table attribute
// "x"`. A ParseError with a column writes one in front of its own. [At] holds
// both: the returned error reads as the sentence, and errors.As finds a
// ParseError that holds the reason and the position apart, so neither states
// the position twice.
package docrefusal

import (
	"cmp"
	"context"
	"errors"

	"ptah.run/core/ptaherr"
)

// refusal is a refusal whose text says where it points.
type refusal struct {
	text string
	at   *ptaherr.ParseError
}

func (r *refusal) Error() string { return r.text }

func (r *refusal) Unwrap() error { return r.at }

// At returns the refusal that reads as text and carries at, whose Err is the
// reason without its position.
func At(at ptaherr.ParseError, text string) error {
	return &refusal{text: text, at: &at}
}

// Position returns the ParseError [At] gave the first refusal of err's chain,
// for the reader that holds the document to complete. It is false where the
// chain has none.
func Position(err error) (*ptaherr.ParseError, bool) {
	placed, ok := errors.AsType[*refusal](err)
	if !ok {
		return nil, false
	}
	return placed.at, true
}

// CallerError is a failure the document did not cause, such as an override
// that gives a variable no value. [Of] passes it on as it is.
type CallerError struct{ Err error }

// Error returns the text of Err.
func (e *CallerError) Error() string { return e.Err.Error() }

// Unwrap returns Err.
func (e *CallerError) Unwrap() error { return e.Err }

// Of returns err as the refusal of the document called file, which is empty
// for one without a name. A refusal with a position gets the name unless it
// names a file already, and any other becomes a ParseError with the name alone.
// The text stays err's. A canceled request and a [CallerError] say nothing about
// the document and come back as they are.
func Of(file string, err error) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if _, caller := errors.AsType[*CallerError](err); caller {
		return err
	}
	if at, placed := Position(err); placed {
		at.File = cmp.Or(at.File, file)
		return err
	}
	return &ptaherr.ParseError{File: file, Err: err}
}
