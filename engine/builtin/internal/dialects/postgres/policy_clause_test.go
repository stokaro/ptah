package postgres_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/engine/builtin/internal/dialects/postgres"
)

// TestPostgreSQLRenderer_PolicyClauseEndsItsLineComment pins the closing
// parenthesis of a policy's clauses. On the line of a comment that ends the
// expression it would be a part of the comment, and the server refuses the
// statement. Two dashes inside a string are no comment.
func TestPostgreSQLRenderer_PolicyClauseEndsItsLineComment(t *testing.T) {
	c := qt.New(t)
	node := ast.NewCreatePolicy("own", "notes").SetUsingExpression("owner = current_user -- own rows").SetWithCheckExpression("note <> '--' -- no dashes")
	plain := ast.NewCreatePolicy("own", "notes").SetUsingExpression("note <> '--'").SetWithCheckExpression("true")

	commented, commentedErr := postgres.NewWithCapabilities(capability.Postgres18(), platform.Postgres).Render(node)
	inString, inStringErr := postgres.NewWithCapabilities(capability.Postgres18(), platform.Postgres).Render(plain)

	c.Assert(commentedErr, qt.IsNil)
	c.Assert(inStringErr, qt.IsNil)
	c.Assert(commented, qt.Equals, "CREATE POLICY \"own\" ON \"notes\"\n"+
		"    USING (owner = current_user -- own rows\n)\n"+
		"    WITH CHECK (note <> '--' -- no dashes\n)\n;\n")
	c.Assert(inString, qt.Equals, "CREATE POLICY \"own\" ON \"notes\"\n    USING (note <> '--')\n    WITH CHECK (true)\n;\n")
}
