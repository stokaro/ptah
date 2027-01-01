package lintkit_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/lintkit"
)

// TestRebuildCandidates_CopiesNoDescriptor holds the cost of a question
// migration lint asks about every file, several times. Reading the sequence
// table through platform.Lookup copies the whole descriptor, dozens of
// allocations, every time; read from a table kept per registry, a file with no
// statement costs the empty reader.
func TestRebuildCandidates_CopiesNoDescriptor(t *testing.T) {
	for _, dialect := range append(platform.DialectSpellings(), "", "nonesuch") {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			candidates := func() { lintkit.RebuildCandidates(dialect, lintkit.Session{}, nil) }
			candidates()

			allocations := testing.AllocsPerRun(100, candidates)

			c.Assert(allocations < 10, qt.IsTrue, qt.Commentf("the call allocated %v times", allocations))
		})
	}
}
