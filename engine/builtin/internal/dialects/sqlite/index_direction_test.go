package sqlite_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/engine/builtin"
)

// TestRenderIndex_SeparatesTheDirectionOfAnExpression writes the direction of
// an expression key after a parenthesis. SQLite keeps the statement as text,
// and a read of `a || b DESC` cannot tell the direction from the expression.
func TestRenderIndex_SeparatesTheDirectionOfAnExpression(t *testing.T) {
	for _, test := range []struct {
		name, want string
		part       ast.IndexPart
	}{
		{name: "an operator", part: ast.IndexPart{Expr: "a || b", Desc: true}, want: "(a || b) DESC"},
		{name: "a call", part: ast.IndexPart{Expr: "lower(a)", Desc: true}, want: "(lower(a)) DESC"},
		{name: "an expression in parentheses", part: ast.IndexPart{Expr: "(a || b)", Desc: true}, want: "(a || b) DESC"},
		{name: "a column under a collation", part: ast.IndexPart{Expr: "a COLLATE NOCASE", Desc: true}, want: "a COLLATE NOCASE DESC"},
		{name: "no direction", part: ast.IndexPart{Expr: "a || b"}, want: "a || b"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			sql, err := builtin.RenderSQL("sqlite", ast.NewIndex("i", "t").SetParts([]ast.IndexPart{test.part}))

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, `CREATE INDEX "i" ON "t" (`+test.want+");\n")
		})
	}
}
