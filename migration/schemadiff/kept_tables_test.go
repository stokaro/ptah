package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// keptTable is a read that holds the table queue, whose reader says to keep it
// undeclared, beside a table with no such reason. A CHECK and a grant are on the
// kept table.
func keptTable() *catalog.Database {
	column := []catalog.Column{{Name: "id", DataType: "integer", UDTName: "int4", IsNullable: "YES"}}
	return &catalog.Database{
		Tables: []catalog.Table{
			{Name: "queue", Type: "TABLE", Columns: column, KeptUndeclared: "the schema does not declare it"},
			{Name: "old", Type: "TABLE", Columns: column},
		},
		Constraints: []catalog.Constraint{{Name: "c", TableName: "queue", Type: "CHECK", CheckClause: new("id > 0")}},
		Roles:       []catalog.Role{{Name: "reader"}},
		Grants:      []catalog.Grant{{Role: "reader", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "queue"}},
	}
}

// A table the reader keeps undeclared is no removal, and neither are its parts.
// The comparison reports it, and drops the other table.
func TestCompareKeptTables_AnUndeclaredOneStays(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{
		Roles:  []schemamodel.Role{{Name: "reader"}},
		Grants: []schemamodel.Grant{{Role: "reader", Privileges: []string{"SELECT"}, OnTable: "queue"}},
	}

	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, keptTable(), "postgres", must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.TablesRemoved.Names(), qt.DeepEquals, []string{"old"})
	c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
	c.Assert(diff.GrantsAdded, qt.HasLen, 0)
	c.Assert(diff.GrantsRemoved, qt.HasLen, 0)
	c.Assert(notesOf(diff), qt.DeepEquals, []string{"table public.queue: the schema does not declare it"})
}

// A declared table is compared as any other, and a document records no reason to
// keep one: the reason does not leave the read.
func TestCompareKeptTables_ADeclaredOneIsCompared(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "queue", StructName: "Queue"}},
		Fields: []schemamodel.Field{
			{Name: "id", StructName: "Queue", Type: "integer", Nullable: true},
			{Name: "z", StructName: "Queue", Type: "integer", Nullable: true},
		},
	}

	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, keptTable(), "postgres", must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.TablesModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsAdded.Names(), qt.DeepEquals, []string{"z"})
	c.Assert(notesOf(diff), qt.HasLen, 0)
}

func notesOf(diff *difftypes.SchemaDiff) []string {
	notes := make([]string, 0, len(diff.UnmanagedFeatures))
	for _, object := range diff.UnmanagedFeatures {
		notes = append(notes, schemaext.UnmanagedObject.Note(object))
	}
	return notes
}
