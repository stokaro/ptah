package atlashclrender_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
)

// TestRender_PrimaryKeyMethod writes a primary key's access method as the
// pinned community binary v1.3.0 does for a MariaDB key built USING HASH,
// measured on MariaDB 11.8.9: `type = HASH` in the primary_key block
// (stokaro/ptah#3853).
func TestRender_PrimaryKeyMethod(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t", PrimaryKey: []string{"id"}, PrimaryKeyMethod: "HASH"}},
		Fields: []schemamodel.Field{{StructName: "T", Name: "id", Type: "INT", Primary: true}},
	}

	result, err := atlashclrender.RenderInspected(database, "app", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: "mariadb"})

	c.Assert(err, qt.IsNil)
	c.Assert(string(result.Data), qt.Matches, `(?s).*primary_key \{\n    columns = \[column\.id\]\n    type\s+= HASH\n  \}.*`)
}

// An inspected primary key carries its name where the dialect's
// description preserves it.
func TestRenderInspected_PrimaryKeyName(t *testing.T) {
	tests := []struct {
		dialect string
		want    string
	}{
		{dialect: "sqlserver", want: `primary_key "t_pk" {`},
		{dialect: "postgres", want: `primary_key "t_pk" {`},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			database := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "T", Name: "t", PrimaryKey: []string{"id"}, PrimaryKeyName: "t_pk"}},
				Fields: []schemamodel.Field{{StructName: "T", Name: "id", Type: "INT", Primary: true}},
			}
			result, err := atlashclrender.RenderInspected(database, "app", atlashclrender.Options{
				HCL: builtintest.Runtime().HCL(), Dialect: test.dialect,
			})
			c.Assert(err, qt.IsNil)
			c.Assert(string(result.Data), qt.Contains, test.want)
		})
	}
}
