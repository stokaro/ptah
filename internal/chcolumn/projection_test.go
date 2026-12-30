package chcolumn_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chcolumn"
)

func TestProjectionQuery(t *testing.T) {
	c := qt.New(t)
	c.Assert(chcolumn.ProjectionQuery("(SELECT 'x;)y' AS v)"), qt.IsNil)
	c.Assert(chcolumn.SameProjection("(SELECT id ORDER BY id)", "(\n SELECT `id` order by `id` )"), qt.IsTrue)
	c.Assert(chcolumn.SameProjection("(SELECT id ORDER BY id)", "(SELECT ID ORDER BY id)"), qt.IsFalse)
	c.Assert(chcolumn.SameProjection("(SELECT 'one')", "(SELECT 'two')"), qt.IsFalse)
}

func TestProjectionQuery_FailurePath(t *testing.T) {
	for _, query := range []string{"", "(SELECT)", "(DELETE FROM t)", "(SELECT 1) (SELECT 2)", "(SELECT 1) ; DROP TABLE t", "(SELECT (1)"} {
		t.Run(query, func(t *testing.T) { qt.New(t).Assert(chcolumn.ProjectionQuery(query), qt.IsNotNil) })
	}
}
