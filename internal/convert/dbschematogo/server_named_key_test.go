package dbschematogo_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/renderer"
	"ptah.run/engine/builtin"
	"ptah.run/internal/convert/dbschematogo"
)

// TestConvert_ServerNamedKeyRendersUnnamed renders the description of a SQL
// Server table whose primary key holds a name the server chose or a name
// somebody chose. Measured on SQL Server 2025, a key declared with no name is
// held as PK__items__3213E83F1435EC19 and reads is_system_named 1. The
// description writes that key with no name, as it was declared, in the
// column's spelling and in the table's, so applied it pairs with the server's
// key and renames nothing. Written as items_pkey, the name Ptah writes for an
// unnamed key of a schema file, the description would ask for a name the
// database does not hold.
func TestConvert_ServerNamedKeyRendersUnnamed(t *testing.T) {
	tests := []struct {
		name      string
		columns   []string
		generated bool
		keyName   string
		want      string
	}{
		{name: "a column's key the server named", columns: []string{"id"}, generated: true,
			keyName: "PK__items__3213E83F1435EC19", want: "[id] int PRIMARY KEY,"},
		{name: "a composite key the server named", columns: []string{"id", "n"}, generated: true,
			keyName: "PK__items__3213E83F1435EC19", want: "PRIMARY KEY ([id], [n])"},
		{name: "a key somebody named", columns: []string{"id"},
			keyName: "items_pk", want: "CONSTRAINT [items_pk] PRIMARY KEY ([id])"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			read := &catalog.Database{
				Tables: []catalog.Table{{Schema: "dbo", Name: "items", Type: "BASE TABLE", Columns: []catalog.Column{
					{Name: "id", DataType: "int", UDTName: "int", IsNullable: "NO", IsPrimaryKey: true},
					{Name: "n", DataType: "int", UDTName: "int", IsNullable: "NO", IsPrimaryKey: len(test.columns) > 1},
				}}},
				Constraints: []catalog.Constraint{{
					Schema: "dbo", TableName: "items", Name: test.keyName, Type: "PRIMARY KEY",
					ColumnNames: test.columns, ColumnName: test.columns[0], GeneratedName: test.generated,
				}},
			}
			runtime := must.Must(builtin.New())
			described := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), read, platform.SQLServer, runtime))

			result, err := renderer.RenderSchema(t.Context(), runtime, renderer.SchemaRequest{
				Target: platform.SQLServer, Schema: described, Capabilities: capability.ForDialect(platform.SQLServer),
			})

			c.Assert(err, qt.IsNil)
			script := strings.Join(result.Statements, "\n")
			c.Assert(script, qt.Contains, test.want)
			c.Assert(script, qt.Not(qt.Contains), "items_pkey")
			c.Assert(script, qt.Not(qt.Contains), "PK__")
		})
	}
}
