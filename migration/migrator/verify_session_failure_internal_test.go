package migrator

// White-box testing required: sessionFailure decides whether a verification
// result may be reported at all, by taking apart the joins the session wrapper
// makes as it unwinds. A caller of the exported API sees one shape of join for
// each driver, and the shapes below have to be told apart whatever driver makes
// them. What a run returns over a session that was lost is in
// verify_session_test.go.
//
// What holds the production path to this decision is that verifyOneCheck is
// its only caller and records the assertion error for it; removing the call
// leaves that record unused and the package does not build.

import (
	"errors"
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"
)

var (
	errAssertionRefused = errors.New("assertion refused by the server")
	errRollbackFailed   = errors.New("roll back transaction: connection reset")
)

// The assertion error is the callback's own signal, raised so the session ends
// rather than commits; it is already in the result and is not the run failing.
// Everything else the session reports is the isolation failing, and a report
// that says verified over one of those is a report about a database nobody
// proved was left alone.
func TestSessionFailure_HappyPath(t *testing.T) {
	t.Run("nothing failed", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(sessionFailure(nil, nil), qt.IsNil)
	})

	t.Run("the assertion error alone is the result, not a failure", func(t *testing.T) {
		c := qt.New(t)
		wrapped := fmt.Errorf("isolated session: %w", errAssertionRefused)
		c.Assert(sessionFailure(wrapped, errAssertionRefused), qt.IsNil)
	})

	t.Run("the assertion error joined with nothing else", func(t *testing.T) {
		c := qt.New(t)
		joined := errors.Join(errAssertionRefused)
		c.Assert(sessionFailure(joined, errAssertionRefused), qt.IsNil)
	})
}

func TestSessionFailure_FailurePath(t *testing.T) {
	// The shape the wrapper actually produces: it joins the callback's error
	// with the rollback that failed after it. Asking whether the assertion
	// error is in there answers yes, which is how the second error goes
	// missing.
	t.Run("a cleanup failure beside the assertion error", func(t *testing.T) {
		c := qt.New(t)
		joined := errors.Join(errAssertionRefused, errRollbackFailed)

		failure := sessionFailure(joined, errAssertionRefused)

		c.Assert(failure, qt.ErrorIs, errRollbackFailed)
		c.Assert(failure, qt.Not(qt.ErrorIs), errAssertionRefused)
	})

	// The discard defer joins again as the wrapper unwinds, so the pair above
	// arrives one level down. A removal that dropped whole branches would take
	// the rollback failure with it.
	t.Run("a cleanup failure nested under a second join", func(t *testing.T) {
		c := qt.New(t)
		nested := errors.Join(errors.Join(errAssertionRefused, errRollbackFailed))

		failure := sessionFailure(nested, errAssertionRefused)

		c.Assert(failure, qt.ErrorIs, errRollbackFailed)
		c.Assert(failure, qt.Not(qt.ErrorIs), errAssertionRefused)
	})

	t.Run("a cleanup failure after an assertion that held", func(t *testing.T) {
		c := qt.New(t)

		failure := sessionFailure(errors.Join(errRollbackFailed), nil)

		c.Assert(failure, qt.ErrorIs, errRollbackFailed)
	})

	t.Run("a session that never opened", func(t *testing.T) {
		c := qt.New(t)
		opening := errors.New("pin isolated query session: pool is closed")

		failure := sessionFailure(opening, nil)

		c.Assert(failure, qt.Equals, opening)
	})
}
