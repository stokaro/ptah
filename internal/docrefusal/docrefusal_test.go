package docrefusal_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/docrefusal"
)

var errReason = errors.New("unknown key")

func TestOf_KeepsThePositionAndTheText(t *testing.T) {
	c := qt.New(t)
	placed := docrefusal.At(ptaherr.ParseError{Line: 3, Column: 5, Err: errReason}, "line 3: unknown key")

	err := docrefusal.Of("a.yaml", fmt.Errorf("table t: %w", placed))

	c.Assert(err, qt.ErrorMatches, `table t: line 3: unknown key`)
	c.Assert(err, qt.ErrorIs, errReason)
	var parse *ptaherr.ParseError
	c.Assert(err, qt.ErrorAs, &parse)
	c.Assert(*parse, qt.Equals, ptaherr.ParseError{File: "a.yaml", Line: 3, Column: 5, Err: errReason})
	c.Assert(parse, qt.ErrorMatches, `a\.yaml:3:5: unknown key`)
}

func TestOf_NamesTheDocumentOfARefusalWithoutAPosition(t *testing.T) {
	c := qt.New(t)

	err := docrefusal.Of("a.yaml", fmt.Errorf("index i: %w", errReason))

	c.Assert(err, qt.ErrorMatches, `index i: unknown key`)
	c.Assert(err, qt.ErrorIs, errReason)
	var parse *ptaherr.ParseError
	c.Assert(err, qt.ErrorAs, &parse)
	c.Assert(parse.File, qt.Equals, "a.yaml")
	c.Assert(parse.Line, qt.Equals, 0)
}

func TestOf_PassesOnWhatTheDocumentDidNotCause(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
	}{
		{name: "no error"},
		{name: "a canceled request", err: fmt.Errorf("read: %w", context.Canceled)},
		{name: "a request past its deadline", err: context.DeadlineExceeded},
		{name: "a caller error", err: &docrefusal.CallerError{Err: errReason}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(docrefusal.Of("a.yaml", test.err), qt.Equals, test.err)
		})
	}
}

func TestPosition_WithoutOne(t *testing.T) {
	c := qt.New(t)

	_, placed := docrefusal.Position(errReason)
	c.Assert(placed, qt.IsFalse)
	_, placed = docrefusal.Position(&ptaherr.ParseError{Line: 1, Err: errReason})
	c.Assert(placed, qt.IsFalse)
}
