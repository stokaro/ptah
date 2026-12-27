package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/google/go-cmp/cmp/cmpopts"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/schemadiff"
)

// A declared sequence that a column of the database owns is not added, whether
// the declaration names its schema or leaves it out: pg_dump writes
// `public.t_id_seq`, and the reader reports a table of the default schema with
// no schema. A sequence of the same name in another schema is another
// sequence, and is added.
func TestCompareOwnedSequence_SchemaOfTheDeclaration(t *testing.T) {
	tests := []struct {
		name      string
		schema    string
		wantAdded []string
	}{
		{name: "no schema", schema: ""},
		{name: "the default schema", schema: "public"},
		{name: "another schema", schema: "app", wantAdded: []string{"app.t_id_seq"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declared := plainDeclaration(schemamodel.Field{Type: "BIGINT", DefaultExpr: "nextval('t_id_seq'::regclass)"})
			declared.Sequences = []schemamodel.Sequence{{Name: "t_id_seq", Schema: test.schema, OwnedBy: "t.id", Increment: new(int64(10))}}

			diff, err := schemadiff.CompareWithDialect(c.Context(), declared, heldSerialColumn("t_id_seq"), "postgres", builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.SequencesAdded.Names(), qt.CmpEquals(cmpopts.EquateEmpty()), test.wantAdded)
		})
	}
}

func TestCompareOwnedSerialDefaultPreservesTheExistingSequence(t *testing.T) {
	for _, test := range []struct {
		name, columnType, declaredType, sequenceType string
		want                                         string
		tablesChanged                                int
	}{
		{name: "a wider sequence stays", columnType: "integer", declaredType: "serial", sequenceType: "bigint"},
		{name: "a narrower renamed sequence widens", columnType: "integer", declaredType: "bigserial", sequenceType: "integer", want: "integer -> bigint", tablesChanged: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			held := explicitlyOwnedSerialDefault(test.columnType, test.sequenceType)
			desired := plainDeclaration(schemamodel.Field{Type: test.declaredType})
			diff, err := schemadiff.CompareWithDialect(c.Context(), desired, held, "postgres", builtintest.Runtime())
			c.Assert(err, qt.IsNil)
			c.Assert(diff.SequencesAdded, qt.HasLen, 0)
			c.Assert(diff.SequencesRemoved, qt.HasLen, 0)
			c.Assert(diff.SequencesModified, qt.HasLen, 0)
			c.Assert(diff.TablesModified, qt.HasLen, test.tablesChanged)
			var change string
			for _, table := range diff.TablesModified {
				for _, column := range table.ColumnsModified {
					c.Assert(column.SerialSequence, qt.Equals, "")
					c.Assert(column.Changes["default_expr"], qt.Equals, "")
					change = column.Changes["sequence_type"]
				}
			}
			c.Assert(change, qt.Equals, test.want)
			c.Assert(held, qt.DeepEquals, explicitlyOwnedSerialDefault(test.columnType, test.sequenceType))
		})
	}
}

func TestCompareOwnedSerialDefaultComparesOptionsWhenDeclared(t *testing.T) {
	c := qt.New(t)
	held := explicitlyOwnedSerialDefault("integer", "bigint")
	desired := plainDeclaration(schemamodel.Field{Type: "integer", DefaultExpr: "nextval('counter')"})
	desired.Sequences = []schemamodel.Sequence{{Name: "counter", AsType: "bigint", OwnedBy: "t.id", Increment: new(int64(4))}}
	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, held, "postgres", builtintest.Runtime())
	c.Assert(err, qt.IsNil)
	c.Assert(diff.TablesModified, qt.HasLen, 0)
	c.Assert(diff.SequencesModified, qt.HasLen, 1)
	c.Assert(diff.SequencesModified[0].Changes, qt.DeepEquals, map[string]string{"increment": "2 -> 4"})
}

func explicitlyOwnedSerialDefault(columnType, sequenceType string) *catalog.Database {
	held := heldSerialColumn("")
	column := &held.Tables[0].Columns[0]
	column.ColumnType, column.DataType, column.UDTName = columnType, columnType, columnType
	column.IsAutoIncrement = false
	column.DefaultSequence = "counter"
	column.ColumnDefault = new("nextval('counter'::regclass)")
	held.Sequences = []catalog.Sequence{{Name: "counter", DataType: sequenceType, OwnedBy: "t.id", Increment: new(int64(2))}}
	return held
}

// A declaration that writes the column plain and declares the sequence the
// column owns keeps the sequence: it leaves with the default only when nothing
// declares it, whether the declaration names its schema or leaves it out. The
// control in another schema declares another sequence, so the column's leaves.
func TestCompareOwnedSequence_DeclaredBesideAPlainColumn(t *testing.T) {
	tests := []struct {
		name        string
		schema      string
		wantRemoved []string
	}{
		{name: "no schema", schema: ""},
		{name: "the default schema", schema: "public"},
		{name: "another schema", schema: "app", wantRemoved: []string{"t_id_seq"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declared := plainDeclaration(schemamodel.Field{Type: "BIGINT"})
			declared.Sequences = []schemamodel.Sequence{{Name: "t_id_seq", Schema: test.schema}}

			diff, err := schemadiff.CompareWithDialect(c.Context(), declared, heldSerialColumn("t_id_seq"), "postgres", builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.SequencesRemoved.Names(), qt.CmpEquals(cmpopts.EquateEmpty()), test.wantRemoved)
		})
	}
}
