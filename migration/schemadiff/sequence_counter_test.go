package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// sequenceChangesOf is the changes of the one modified sequence, and nil where
// none is modified.
func sequenceChangesOf(modified []difftypes.SequenceDiff) map[string]string {
	for _, sequence := range modified {
		return sequence.Changes
	}
	return nil
}

// SQL Server moves the counter to a changed start, so a start the counter has
// reached, in the direction the sequence counts, is no change. PostgreSQL's
// reader reports no counter, and its START WITH moves none.
func TestCompareWithDialect_SequenceStartAndCounter(t *testing.T) {
	tests := []struct {
		name                       string
		dialect                    string
		declared, start, increment int64
		counter                    *int64
		want                       map[string]string
	}{
		{name: "below the counter", dialect: platform.SQLServer, declared: 1, start: 1000, increment: 1, counter: new(int64(1200))},
		{name: "at the counter", dialect: platform.SQLServer, declared: 1200, start: 1000, increment: 1, counter: new(int64(1200))},
		{name: "above the counter", dialect: platform.SQLServer, declared: 5000, start: 1000, increment: 1, counter: new(int64(1200)),
			want: map[string]string{"start": "1000 -> 5000"}},
		{name: "above the counter of a descending sequence", dialect: platform.SQLServer, declared: 5000, start: 1000, increment: -1, counter: new(int64(800))},
		{name: "below the counter of a descending sequence", dialect: platform.SQLServer, declared: 1, start: 1000, increment: -1, counter: new(int64(800)),
			want: map[string]string{"start": "1000 -> 1"}},
		{name: "a reader that reports no counter", dialect: platform.Postgres, declared: 1, start: 1000, increment: 1,
			want: map[string]string{"start": "1000 -> 1"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := &schemamodel.Database{Sequences: []schemamodel.Sequence{{Name: "s", Start: &test.declared}}}
			held := &catalog.Database{Sequences: []catalog.Sequence{{Name: "s", Start: &test.start, Increment: &test.increment, LastValue: test.counter}}}

			diff, err := schemadiff.CompareWithDialect(t.Context(), desired, held, test.dialect, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(sequenceChangesOf(diff.SequencesModified), qt.DeepEquals, test.want)
		})
	}
}

// A type has a name per catalog and per frontend: SQL Server reports int, and a
// parsed annotation carries integer.
func TestCompareWithDialect_SequenceTypeNames(t *testing.T) {
	tests := []struct {
		name, dialect, declared, held string
		want                          map[string]string
	}{
		{name: "the name an annotation carries", dialect: platform.SQLServer, declared: "integer", held: "int"},
		{name: "a PostgreSQL name", dialect: platform.SQLServer, declared: "INT8", held: "bigint"},
		{name: "a PostgreSQL name on PostgreSQL", dialect: platform.Postgres, declared: "int", held: "integer"},
		{name: "a wider type", dialect: platform.SQLServer, declared: "bigint", held: "int", want: map[string]string{"as": "int -> bigint"}},
		{name: "a type no annotation names", dialect: platform.SQLServer, declared: "int", held: "tinyint", want: map[string]string{"as": "tinyint -> int"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := &schemamodel.Database{Sequences: []schemamodel.Sequence{{Name: "s", AsType: test.declared}}}
			held := &catalog.Database{Sequences: []catalog.Sequence{{Name: "s", DataType: test.held}}}

			diff, err := schemadiff.CompareWithDialect(t.Context(), desired, held, test.dialect, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(sequenceChangesOf(diff.SequencesModified), qt.DeepEquals, test.want)
		})
	}
}

// TestCompareWithDialect_AReversedSequence declares another direction. The
// counter is past the declared start in the direction it counted, and those
// values are the ones it issued, so the start is a change beside the increment.
func TestCompareWithDialect_AReversedSequence(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{Sequences: []schemamodel.Sequence{{Name: "s", Start: new(int64(120)), Increment: new(int64(-1))}}}
	held := &catalog.Database{Sequences: []catalog.Sequence{{Name: "s", Start: new(int64(100)), Increment: new(int64(1)), LastValue: new(int64(149))}}}

	diff, err := schemadiff.CompareWithDialect(t.Context(), desired, held, platform.SQLServer, must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(sequenceChangesOf(diff.SequencesModified), qt.DeepEquals, map[string]string{"start": "100 -> 120", "increment": "1 -> -1"})
}
