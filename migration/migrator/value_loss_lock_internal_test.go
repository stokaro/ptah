package migrator

// White-box testing required: the public precondition pass would encounter
// an injected read failure before reaching the second scan under the lock.
import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestLockedRecheck_DoesNotInferAWriteFromAReadError(t *testing.T) {
	c := qt.New(t)
	g := valueLossGuard{rule: func(string) error { return context.DeadlineExceeded }}
	err := g.recheck(t.Context(), nil, []guardedCheck{{check: Check{Name: "prices.amount", Kind: CheckKindRoundedValues, Assert: "SELECT 1"}}})
	c.Assert(err, qt.ErrorIs, context.DeadlineExceeded)
	c.Assert(err.Error(), qt.Contains, "under the table lock")
	c.Assert(err.Error(), qt.Not(qt.Contains), "a row written since")
}
