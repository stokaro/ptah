package collatedkey_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/collatedkey"
)

// TestRead_CopiesNoDescriptor holds the cost of the questions the SQLite
// reader asks about every column definition and every index key of a database.
// Reading the answer through platform.Lookup copies the whole descriptor,
// dozens of allocations, every time. Read from a table kept per registry, an
// empty text costs the lexer that finds nothing in it, and no more.
func TestRead_CopiesNoDescriptor(t *testing.T) {
	for _, dialect := range append(platform.DialectSpellings(), "", "nonesuch") {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			read := func() {
				collatedkey.Read(dialect, "")
				collatedkey.ColumnCollation(dialect, "")
			}
			read()

			allocations := testing.AllocsPerRun(100, read)

			c.Assert(allocations < 10, qt.IsTrue, qt.Commentf("the two calls allocated %v times", allocations))
		})
	}
}
