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
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/dbschematogo"
)

// TestConvert_ServerNamedCheckRendersUnnamed renders the description of a SQL
// Server table holding the CHECK (n > 0) under a name the server chose or a
// name somebody chose. Measured on SQL Server 2025, an unnamed CHECK is held
// as CK__items__n__4AB81AF0 and reads is_system_named 1. The description
// writes that CHECK with no name, as it was declared, so applied it pairs with
// the server's CHECK by its condition and renames nothing. Written as
// items_n_check, the name Ptah writes for an unnamed CHECK of a schema file,
// the description would ask for a name the database does not hold.
func TestConvert_ServerNamedCheckRendersUnnamed(t *testing.T) {
	tests := []struct {
		name      string
		generated bool
		want      string
	}{
		{name: "the server chose the name", generated: true, want: "CHECK (([n]>(0)))"},
		{name: "somebody chose the name", want: "CONSTRAINT [CK__items__n__4AB81AF0] CHECK (([n]>(0)))"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			read := &catalog.Database{
				Tables: []catalog.Table{{Schema: "dbo", Name: "items", Type: "BASE TABLE", Columns: []catalog.Column{
					{Name: "id", DataType: "int", UDTName: "int", IsNullable: "NO", IsPrimaryKey: true},
					{Name: "n", DataType: "int", UDTName: "int", IsNullable: "YES"},
				}}},
				Constraints: []catalog.Constraint{{
					Schema: "dbo", TableName: "items", Name: "CK__items__n__4AB81AF0", Type: "CHECK",
					CheckClause: new("([n]>(0))"), GeneratedName: test.generated,
				}},
			}
			runtime := builtintest.Runtime()
			described := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), read, platform.SQLServer, runtime))

			result, err := renderer.RenderSchema(t.Context(), runtime, renderer.SchemaRequest{
				Target: platform.SQLServer, Schema: described, Capabilities: capability.ForDialect(platform.SQLServer),
			})

			c.Assert(err, qt.IsNil)
			script := strings.Join(result.Statements, "\n")
			c.Assert(script, qt.Contains, test.want)
			c.Assert(script, qt.Not(qt.Contains), "items_n_check")
		})
	}
}
