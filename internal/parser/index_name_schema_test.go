package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/internal/parser"
)

// TestParseCreateIndex_NameSchema_HappyPath reads a SQLite index whose name
// carries its table's schema, and states the index's name and the table the
// parser puts it on. Measured on sqlite3 3.54.0: `CREATE INDEX main.i ON t`
// and `CREATE INDEX "Main".i ON t` create the index on main.t, the default
// schema, and `CREATE INDEX aux.i ON t` creates it on aux.t.
func TestParseCreateIndex_NameSchema_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		sql       string
		wantName  string
		wantTable string
	}{
		{name: "the default schema", sql: "CREATE INDEX main.i ON t (a)", wantName: "i", wantTable: "t"},
		{name: "the default schema quoted in another case", sql: `CREATE INDEX "Main".i ON t (a)`, wantName: "i", wantTable: "t"},
		{name: "an attached schema", sql: "CREATE INDEX aux.i ON t (a)", wantName: "i", wantTable: "aux.t"},
		{name: "no schema", sql: "CREATE INDEX i ON t (a)", wantName: "i", wantTable: "t"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect(platform.SQLite)).Parse()

			c.Assert(err, qt.IsNil)
			c.Assert(statements.Statements, qt.HasLen, 1)
			index, ok := statements.Statements[0].(*ast.IndexNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(index.Name, qt.Equals, test.wantName)
			c.Assert(index.Table, qt.Equals, test.wantTable)
		})
	}
}
