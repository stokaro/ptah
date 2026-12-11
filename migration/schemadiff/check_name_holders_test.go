package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// checkNameHolderSchemas declares t (id, n bigint) with an unnamed CHECK on n
// and u (id, m), and reads them back with n an int under a CHECK the server
// named and u holding a CHECK named t_n_check, in schema.
func checkNameHolderSchemas(schema string) (*schemamodel.Database, *catalog.Database) {
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}, {StructName: "U", Name: "u"}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "id", Type: "int", Primary: true},
			{StructName: "T", Name: "n", Type: "bigint", Nullable: true, Check: "n > 0"},
			{StructName: "U", Name: "id", Type: "int", Primary: true},
			{StructName: "U", Name: "m", Type: "int", Nullable: true},
		},
	}
	current := &catalog.Database{
		Tables: []catalog.Table{
			{Name: "t", Schema: schema, Type: "BASE TABLE", Columns: []catalog.Column{
				{Name: "id", DataType: "int", UDTName: "int4", IsNullable: "NO", IsPrimaryKey: true},
				{Name: "n", DataType: "int", UDTName: "int4", IsNullable: "YES"},
			}},
			{Name: "u", Schema: schema, Type: "BASE TABLE", Columns: []catalog.Column{
				{Name: "id", DataType: "int", UDTName: "int4", IsNullable: "NO", IsPrimaryKey: true},
				{Name: "m", DataType: "int", UDTName: "int4", IsNullable: "YES"},
			}},
		},
		Constraints: []catalog.Constraint{
			{
				Name: "CK__t__n__4AB81AF0", TableName: "t", Schema: schema, Type: "CHECK", ColumnName: "n",
				ColumnNames: []string{"n"}, CheckClause: new("n > 0"), GeneratedName: true,
			},
			{Name: "t_n_check", TableName: "u", Schema: schema, Type: "CHECK", ColumnName: "m", ColumnNames: []string{"m"}, CheckClause: new("m > 0")},
		},
	}
	return desired, current
}

// TestCompareWithDatabase_CheckNameHolders_HappyPath compares t, whose
// column n changes type under a CHECK the server named that the declaration
// names t_n_check, beside u, which holds a CHECK of that name. SQL Server
// keeps the constraint names of a schema in one namespace
// ([descriptor.Comparison.SharedObjectNamespace]), so the comparison records
// u's CHECK as a holder of the name for the planner to weigh. PostgreSQL keeps
// them per table, and the comparison records nothing: a planner of a target
// that cannot read the field, such as a provider's, refuses a diff that
// carries it.
func TestCompareWithDatabase_CheckNameHolders_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		schema  string
		want    map[string][]string
	}{
		{name: "SQL Server", dialect: "sqlserver", schema: "dbo", want: map[string][]string{"t_n_check": {"u.t_n_check"}}},
		{name: "PostgreSQL", dialect: "postgres", schema: "public", want: make(map[string][]string)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := checkNameHolderSchemas(test.schema)

			diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), desired, current,
				serverInfo(test.dialect, test.schema), nil, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 1)
			got := make(map[string][]string)
			for name, holders := range diff.TablesModified[0].CheckNameHolders {
				for _, holder := range holders {
					got[name] = append(got[name], holder.TableName+"."+holder.Name)
				}
			}
			c.Assert(got, qt.DeepEquals, test.want)
			c.Assert(diff.TablesModified[0].ServerNamedChecks, qt.DeepEquals, map[string]string{"CK__t__n__4AB81AF0": "t_n_check"})
		})
	}
}
