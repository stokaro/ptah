package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/engine/builtin"
)

// TestRenderSQL_AnIndexOnADottedColumn indexes a column named "a.b". A key names
// a column of the indexed table, so the name is one quoted identifier: written
// as "a"."b" it is a column of another table, which every server refuses.
func TestRenderSQL_AnIndexOnADottedColumn(t *testing.T) {
	tests := []struct {
		dialect string
		parts   []ast.IndexPart
		want    string
	}{
		{dialect: platform.SQLite, want: `CREATE INDEX "i" ON "t" ("a.b");` + "\n"},
		{dialect: platform.Postgres, want: `CREATE INDEX "i" ON "t" ("a.b");` + "\n"},
		{dialect: platform.MySQL, want: "CREATE INDEX `i` ON `t` (`a.b`);\n"},
		{dialect: platform.MariaDB, want: "CREATE INDEX `i` ON `t` (`a.b`);\n"},
		{dialect: platform.SQLServer, want: "CREATE INDEX [i] ON [t] ([a.b]);\n"},
		{dialect: platform.Oracle, want: `CREATE INDEX i ON t ("a.b");` + "\n"},
		{
			dialect: platform.MySQL, parts: []ast.IndexPart{{Name: "a.b", Prefix: "7", Desc: true}, {Expr: "lower(`a.b`)"}},
			want: "CREATE INDEX `i` ON `t` (`a.b` (7) DESC, (lower(`a.b`)));\n",
		},
		{
			dialect: platform.SQLite, parts: []ast.IndexPart{{Name: "a.b", Desc: true}, {Expr: `lower("a.b")`}},
			want: `CREATE INDEX "i" ON "t" ("a.b" DESC, lower("a.b"));` + "\n",
		},
	}
	for _, test := range tests {
		t.Run(test.want, func(t *testing.T) {
			c := qt.New(t)
			index := &ast.IndexNode{Name: "i", Table: "t", Columns: []string{"a.b"}, Parts: test.parts}

			sql, err := builtin.RenderSQL(test.dialect, index)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, test.want)
		})
	}
}
