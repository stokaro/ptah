package movedtables_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/planext"
	"ptah.run/internal/cli/internal/movedtables"
)

// TestFlagName_IsWhatTheRefusalNames pins the flag to the request the
// planner's refusal names: the refusal is how an operator learns the flag.
func TestFlagName_IsWhatTheRefusalNames(t *testing.T) {
	c := qt.New(t)

	c.Assert("--"+movedtables.FlagName, qt.Equals, planext.DefaultMovedTablesRequest)
}
