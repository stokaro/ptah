package txcontrol_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/txcontrol"
)

// TestControls_CopiesNoDescriptor holds the cost of the questions the migrator
// and migration lint ask about every statement of a migration. Reading the
// grammar facts through platform.Lookup copies the whole descriptor, dozens of
// allocations, every time; read from a table kept per registry, an empty
// statement costs the readers that find nothing in it.
func TestControls_CopiesNoDescriptor(t *testing.T) {
	for _, dialect := range append(platform.DialectSpellings(), "", "nonesuch") {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			ask := func() {
				txcontrol.Controls("", dialect)
				txcontrol.UnreadDynamicSQL("", dialect)
			}
			ask()

			allocations := testing.AllocsPerRun(100, ask)

			c.Assert(allocations < 10, qt.IsTrue, qt.Commentf("the two calls allocated %v times", allocations))
		})
	}
}
