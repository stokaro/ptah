package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

// TestTableColumnsWithDialect_ACallQualifiedByItsTablesSchemaIsTheCall pins
// that a default calling a user-defined routine compares equal to the call the
// catalog stores qualified by the schema that holds the table. CockroachDB
// v26.4.1 stores `DEFAULT g()` as `public.g()`, and compared as stored the
// plan sets the default again on every run (stokaro/ptah#6895).
func TestTableColumnsWithDialect_ACallQualifiedByItsTablesSchemaIsTheCall(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		schema   string
		declared string
		reported string
		want     map[string]string
	}{
		{
			name:     "an unqualified call and the call the catalog qualifies",
			dialect:  platform.CockroachDB,
			declared: "g()",
			reported: "public.g()",
			want:     nil,
		},
		{
			name:     "a qualified call and the call the catalog qualifies",
			dialect:  platform.CockroachDB,
			declared: "public.g()",
			reported: "public.g()",
			want:     nil,
		},
		{
			name:     "a call inside an expression",
			dialect:  platform.CockroachDB,
			declared: "g() + 1",
			reported: "public.g() + 1",
			want:     nil,
		},
		{
			name:     "a table in another schema",
			dialect:  platform.CockroachDB,
			schema:   "app",
			declared: "g()",
			reported: "app.g()",
			want:     nil,
		},
		{
			name:     "a call into another schema",
			dialect:  platform.CockroachDB,
			declared: "g()",
			reported: "other.g()",
			want:     map[string]string{"default_expr": "other.g() -> g()"},
		},
		{
			name:     "a call of another routine",
			dialect:  platform.CockroachDB,
			declared: "h()",
			reported: "public.g()",
			want:     map[string]string{"default_expr": "public.g() -> h()"},
		},
		{
			name:     "a dialect whose catalog prints the call as declared",
			dialect:  platform.Postgres,
			declared: "g()",
			reported: "public.g()",
			want:     map[string]string{"default_expr": "public.g() -> g()"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			genTable := schemamodel.Table{StructName: "T", Name: "t7", Schema: test.schema}
			dbTable := catalog.Table{Name: "t7", Schema: test.schema, Columns: []catalog.Column{
				{Name: "id", DataType: "bigint", IsNullable: "NO", ColumnDefault: new(test.reported)},
			}}
			desired := &schemamodel.Database{
				Tables: []schemamodel.Table{genTable},
				Fields: []schemamodel.Field{{StructName: "T", Name: "id", Type: "bigint", DefaultExpr: test.declared}},
			}

			diff := compare.TableColumnsWithDialect(genTable, dbTable, desired, test.dialect)

			var got map[string]string
			for _, column := range diff.ColumnsModified {
				got = column.Changes
			}
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestTableColumnsWithDialect_AStringNamingACallIsNotTheCall pins that the
// reading leaves a literal alone: a text column whose default is the string
// `public.g()` does not store the string `g()`.
func TestTableColumnsWithDialect_AStringNamingACallIsNotTheCall(t *testing.T) {
	c := qt.New(t)
	genTable := schemamodel.Table{StructName: "T", Name: "t7"}
	dbTable := catalog.Table{Name: "t7", Columns: []catalog.Column{
		{Name: "s", DataType: "text", IsNullable: "YES", ColumnDefault: new("'public.g()':::STRING")},
	}}
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{genTable},
		Fields: []schemamodel.Field{{StructName: "T", Name: "s", Type: "text", Nullable: true, DefaultExpr: "'g()'"}},
	}

	diff := compare.TableColumnsWithDialect(genTable, dbTable, desired, platform.CockroachDB)

	c.Assert(diff.ColumnsModified, qt.HasLen, 1)
	c.Assert(diff.ColumnsModified[0].Changes, qt.DeepEquals, map[string]string{"default_expr": "'public.g()':::STRING -> 'g()'"})
}
