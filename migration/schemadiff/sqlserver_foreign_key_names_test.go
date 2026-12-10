package schemadiff_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// TestCompareWithDatabase_SQLServerUnnamedForeignKey_HappyPath compares a
// declaration whose foreign key carries no name with an empty SQL Server
// database. The comparison asks the server about every name before the plan
// names the key, and checks the answer covers the named declaration, so the
// name the plan writes has to be among the names asked about. Without it the
// comparison refuses its own snapshot: identifier semantics snapshot does not
// resolve "fk_orders_doc_id" (stokaro/ptah#7309).
func TestCompareWithDatabase_SQLServerUnnamedForeignKey_HappyPath(t *testing.T) {
	tables := []schemamodel.Table{{StructName: "Document", Name: "documents"}, {StructName: "Order", Name: "orders"}}
	keys := []schemamodel.Field{
		{StructName: "Document", Name: "id", Type: "INT", Primary: true},
		{StructName: "Order", Name: "id", Type: "INT", Primary: true},
	}
	tests := []struct {
		name    string
		desired *schemamodel.Database
	}{
		{
			name: "on a field",
			desired: &schemamodel.Database{Tables: tables, Fields: append(slices.Clone(keys),
				schemamodel.Field{StructName: "Order", Name: "doc_id", Type: "INT", Foreign: "documents(id)"},
			)},
		},
		{
			name: "as a table constraint",
			desired: &schemamodel.Database{
				Tables: tables,
				Fields: append(slices.Clone(keys), schemamodel.Field{StructName: "Order", Name: "doc_id", Type: "INT"}),
				Constraints: []schemamodel.Constraint{
					{StructName: "Order", Type: "FOREIGN KEY", Columns: []string{"doc_id"}, ForeignTable: "documents", ForeignColumn: "id"},
				},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDatabase(c.Context(), caseInsensitiveDatabase, test.desired, &catalog.Database{}, nil, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesAdded.Names(), qt.ContentEquals, []string{"documents", "orders"})
			c.Assert(createdForeignKeyNames(diff), qt.DeepEquals, []string{"fk_orders_doc_id"})
		})
	}
}

// createdForeignKeyNames lists the name of every foreign key diff creates,
// inside a created table or added to a held one, sorted and each once: a diff
// carries a table constraint of a created table both in the table and among
// the added constraints.
func createdForeignKeyNames(diff *difftypes.SchemaDiff) []string {
	var names []string
	for _, created := range diff.TablesAdded {
		for _, field := range created.Fields {
			names = append(names, field.ForeignKeyName)
		}
		for _, constraint := range created.Constraints {
			names = append(names, constraint.Name)
		}
	}
	names = append(names, diff.ConstraintsAdded.Names()...)
	names = slices.DeleteFunc(names, func(name string) bool { return name == "" })
	slices.Sort(names)
	return slices.Compact(names)
}
