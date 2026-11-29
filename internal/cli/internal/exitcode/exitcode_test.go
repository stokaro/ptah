package exitcode_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/internal/exitcode"
)

func TestCodeReturnsWrappedExitCode(t *testing.T) {
	c := qt.New(t)

	err := fmt.Errorf("wrapped: %w", exitcode.New(2, fmt.Errorf("boom")))

	c.Assert(exitcode.Code(err, 1), qt.Equals, 2)
}

func TestCodeReturnsFallback(t *testing.T) {
	c := qt.New(t)

	c.Assert(exitcode.Code(fmt.Errorf("boom"), 1), qt.Equals, 1)
}

func TestOwned_HappyPath(t *testing.T) {
	c := qt.New(t)

	err := fmt.Errorf("wrapped: %w", exitcode.Owned(2, fmt.Errorf("boom")))

	c.Assert(exitcode.Code(err, 1), qt.Equals, 2)
	c.Assert(exitcode.IsOwned(err), qt.IsTrue)
	c.Assert(err, qt.ErrorMatches, "wrapped: boom")
}

// The control: a code set with New, or no code at all, is not owned.
func TestIsOwned_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "a code set with New", err: exitcode.New(2, fmt.Errorf("boom"))},
		{name: "no code", err: fmt.Errorf("boom")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(exitcode.IsOwned(test.err), qt.IsFalse)
		})
	}
}
