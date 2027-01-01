package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/schemadiff"
)

// TestCompareWithDialect_KeyWithoutASchemaInItsTablesDatabase compares a
// foreign key of app.children declared as REFERENCES parents with the key the
// MySQL server holds into app.parents. MySQL reads such a reference in the
// referencing table's database, which is where the plan resolves it, so the
// two are one key and the comparison changes nothing. Read in the
// connection's database, the reference names another table, and every
// comparison drops and adds the key (stokaro/ptah#7459).
func TestCompareWithDialect_KeyWithoutASchemaInItsTablesDatabase(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Parent", Schema: "app", Name: "parents"},
			{StructName: "Child", Schema: "app", Name: "children"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Parent", Name: "id", Type: "INT", Primary: true},
			{StructName: "Child", Name: "id", Type: "INT", Primary: true},
			{StructName: "Child", Name: "parent_id", Type: "INT", Nullable: true},
		},
		Constraints: []schemamodel.Constraint{{
			StructName:     "Child",
			Name:           "fk_p",
			Type:           "FOREIGN KEY",
			Columns:        []string{"parent_id"},
			ForeignTable:   "parents",
			ForeignColumns: []string{"id"},
		}},
	}
	schemamodel.Finalize(desired)
	current := &catalog.Database{
		Tables: []catalog.Table{
			{Name: "parents", Schema: "app", Type: "BASE TABLE", Columns: []catalog.Column{
				{Name: "id", DataType: "int", ColumnType: "int", IsNullable: "NO", IsPrimaryKey: true},
			}},
			{Name: "children", Schema: "app", Type: "BASE TABLE", Columns: []catalog.Column{
				{Name: "id", DataType: "int", ColumnType: "int", IsNullable: "NO", IsPrimaryKey: true},
				{Name: "parent_id", DataType: "int", ColumnType: "int", IsNullable: "YES"},
			}},
		},
		Constraints: []catalog.Constraint{
			{Name: "PRIMARY", TableName: "parents", Schema: "app", Type: "PRIMARY KEY", ColumnName: "id"},
			{Name: "PRIMARY", TableName: "children", Schema: "app", Type: "PRIMARY KEY", ColumnName: "id"},
			{
				Name: "fk_p", TableName: "children", Schema: "app", Type: "FOREIGN KEY", ColumnName: "parent_id",
				ForeignTable: new("parents"), ForeignSchema: "app", ForeignColumn: new("id"),
				DeleteRule: new("NO ACTION"), UpdateRule: new("NO ACTION"),
			},
		},
	}

	diff := must.Must(schemadiff.CompareWithDialect(t.Context(), desired, current, platform.MySQL, builtintest.Runtime()))

	c.Assert(diff.ConstraintsAdded, qt.HasLen, 0)
	c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
}
