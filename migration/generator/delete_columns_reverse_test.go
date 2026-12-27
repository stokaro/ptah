package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/postgres/pgtable"
)

// TestPlanBidirectionalSchemaDiff_RestoresTheDeleteColumnList removes a
// composite foreign key whose ON DELETE SET NULL is limited to one column,
// alone and with its table, and rolls back. Without the list the key would
// clear every referencing column, a tenant id among them.
func TestPlanBidirectionalSchemaDiff_RestoresTheDeleteColumnList(t *testing.T) {
	parent := catalog.Table{Name: "parents", Schema: "public", Type: "BASE TABLE", Columns: []catalog.Column{
		{Name: "tenant", DataType: "integer", UDTName: "int4", IsNullable: "NO", IsPrimaryKey: true, OrdinalPosition: 1},
		{Name: "id", DataType: "integer", UDTName: "int4", IsNullable: "NO", IsPrimaryKey: true, OrdinalPosition: 2},
	}}
	child := catalog.Table{Name: "children", Schema: "public", Type: "BASE TABLE", Columns: []catalog.Column{
		{Name: "tenant", DataType: "integer", UDTName: "int4", IsNullable: "YES", OrdinalPosition: 1},
		{Name: "parent_id", DataType: "integer", UDTName: "int4", IsNullable: "YES", OrdinalPosition: 2},
	}}
	parentTable := schemamodel.Table{StructName: "Parent", Name: "parents", PrimaryKey: []string{"tenant", "id"}}
	parentFields := []schemamodel.Field{{StructName: "Parent", Name: "tenant", Type: "INTEGER"}, {StructName: "Parent", Name: "id", Type: "INTEGER"}}
	for _, test := range []struct {
		name   string
		tables []schemamodel.Table
		fields []schemamodel.Field
	}{
		{name: "the key alone", tables: []schemamodel.Table{parentTable, {StructName: "Child", Name: "children"}}, fields: append([]schemamodel.Field{
			{StructName: "Child", Name: "tenant", Type: "INTEGER", Nullable: true}, {StructName: "Child", Name: "parent_id", Type: "INTEGER", Nullable: true},
		}, parentFields...)},
		{name: "the key with its table", tables: []schemamodel.Table{parentTable}, fields: parentFields},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			current := &catalog.Database{Tables: []catalog.Table{parent, child},
				Constraints: []catalog.Constraint{
					{Name: "parents_pkey", TableName: "parents", Schema: "public", Type: "PRIMARY KEY", ColumnNames: []string{"tenant", "id"}},
					{Name: "children_parent_fk", TableName: "children", Schema: "public", Type: "FOREIGN KEY",
						ColumnNames: []string{"tenant", "parent_id"}, ForeignTable: new("parents"), ForeignSchema: "public", ForeignColumns: []string{"tenant", "id"},
						DeleteRule: new("SET NULL"), UpdateRule: new("NO ACTION"),
						Facets: must.Must(pgtable.WithObservedDeleteColumns(schemaext.Facets{}, []string{"parent_id"}))},
				},
				FeatureCoverage: must.Must(pgtable.DeleteColumnsCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)),
			}
			desired := &schemamodel.Database{Tables: test.tables, Fields: test.fields,
				FeatureCoverage: must.Must(pgtable.DeleteColumnsCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))}

			down := rollbackStatements(c, desired, current)

			c.Assert(statementsWith(down, "FOREIGN KEY"), qt.HasLen, 1, qt.Commentf("%q", down))
			c.Assert(statementsWith(down, "FOREIGN KEY")[0], qt.Contains, "ON DELETE SET NULL (\"parent_id\")", qt.Commentf("%q", down))
		})
	}
}
