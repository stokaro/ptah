package sqlsyntax_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/sqlsyntax"
)

// TestReads_CopiesNoDescriptor holds the cost of a question migration lint
// asks about every statement it could not parse. Reading the answer through
// platform.Lookup copies the whole descriptor, dozens of allocations, every
// time; read from a table kept per registry, it allocates nothing.
func TestReads_CopiesNoDescriptor(t *testing.T) {
	for _, dialect := range append(platform.DialectSpellings(), "", "nonesuch") {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			reads := func() { sqlsyntax.Reads(dialect) }
			reads()

			c.Assert(testing.AllocsPerRun(100, reads), qt.Equals, float64(0))
		})
	}
}
