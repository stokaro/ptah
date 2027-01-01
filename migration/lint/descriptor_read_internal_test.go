package lint

// White-box testing required: the readers below are unexported, and every
// exported lint call allocates for reasons of its own, so only a measurement
// of the readers themselves can say that they copy no descriptor.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/internal/lintkit"
)

// TestTypeChangeReaders_CopyNoDescriptor holds the cost of the questions
// data-dependent/alter-column-type asks about every file and every type change.
// Read through platform.Lookup, each answer copies the whole descriptor,
// dozens of allocations; read from a table kept per registry, a file without
// statements costs next to nothing.
func TestTypeChangeReaders_CopyNoDescriptor(t *testing.T) {
	read := lintkit.NewStates(lintext.Baseline{Reads: []lintext.BaselineRead{{Version: 1}}})[1]
	readers := []struct {
		name string
		read func(file *File)
	}{
		{name: "changes", read: func(file *File) { mysqlChangesByStatement(file) }},
		{name: "one statement", read: func(file *File) { typeUnchangedByState(file, 0, nil) }},
	}
	for _, reader := range readers {
		for _, dialect := range append(platform.DialectSpellings(), "", "nonesuch") {
			t.Run(reader.name+"/"+dialect, func(t *testing.T) {
				c := qt.New(t)
				file := &File{IsUp: true, dialect: dialect, baseline: read, Statements: []Statement{{}}}
				reader.read(file)

				allocations := testing.AllocsPerRun(20, func() { reader.read(file) })

				c.Assert(allocations < 10, qt.IsTrue, qt.Commentf("the reader allocated %v times", allocations))
			})
		}
	}
}
