package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
)

// SET EXPRESSION changes an existing expression. It cannot turn a plain
// column back into a generated one. The rollback can still undo other changes.
func TestPlanBidirectionalSchemaDiff_DroppedStoredExpression(t *testing.T) {
	c := qt.New(t)
	const before = "CREATE TABLE t (a int, c int GENERATED ALWAYS AS (a + 1) STORED);"
	const after = "CREATE TABLE t (a int, c int, added int);"

	up, down, err := unnamedConstraintPlan(c, platform.Postgres, before, after)

	c.Assert(err, qt.IsNil)
	c.Assert(up, qt.Contains, "DROP EXPRESSION")
	c.Assert(down, qt.Not(qt.Contains), "SET EXPRESSION")
	c.Assert(down, qt.Contains, "restore the generation expression of t.c by hand")
	c.Assert(down, qt.Contains, "DROP COLUMN")
}
