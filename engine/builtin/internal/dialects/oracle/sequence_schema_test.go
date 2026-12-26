package oracle_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/engine/builtin"
)

// TestSequence_KeepsItsSchema writes a sequence in the schema it is declared
// in. Without it a session of another account creates the sequence there, and
// an ALTER or a DROP reaches that account's sequence of the same name. A dot
// in the name is a character of it, since a node holds the schema apart.
func TestSequence_KeepsItsSchema(t *testing.T) {
	tests := []struct {
		name string
		node ast.Node
		want string
	}{
		{name: "create", node: ast.NewCreateSequence("s1").SetSchema("app"), want: "CREATE SEQUENCE app.s1;\n"},
		{name: "alter", node: ast.NewAlterSequence("s1").SetSchema("app").SetCache(50), want: "ALTER SEQUENCE app.s1 CACHE 50;\n"},
		{name: "drop", node: ast.NewDropSequence("s1").SetSchema("app"), want: "DROP SEQUENCE app.s1;\n"},
		{name: "no schema", node: ast.NewCreateSequence("s1"), want: "CREATE SEQUENCE s1;\n"},
		{name: "quoted names", node: ast.NewCreateSequence(`"Mixed"`).SetSchema(`"app"`), want: "CREATE SEQUENCE \"app\".\"Mixed\";\n"},
		{name: "a dot in the name", node: ast.NewCreateSequence("a.b"), want: "CREATE SEQUENCE \"a.b\";\n"},
		{name: "a dot in the name beside a schema", node: ast.NewDropSequence("a.b").SetSchema("app"), want: "DROP SEQUENCE app.\"a.b\";\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sql, err := builtin.RenderSQL("oracle", test.node)
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, test.want)
		})
	}
}
