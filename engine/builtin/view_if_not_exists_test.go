package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
)

// A view's IF NOT EXISTS comes from a schema file the parser read, and a plan
// creates a view only where it knows none exists, so every renderer refuses a
// node that asks for it. Written without the guard, the statement would fail
// where the node asked for a skip.
func TestRenderSQL_ViewIfNotExists_FailurePath(t *testing.T) {
	for _, dialect := range []string{"postgres", "yugabytedb", "cockroachdb", "mysql", "mariadb", "sqlite", "clickhouse", "oracle", "sqlserver"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			sql, err := builtin.RenderSQL(dialect, &ast.CreateViewNode{Name: "v", Body: "SELECT 1 AS x", IfNotExists: true})

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*view v asks for IF NOT EXISTS, which a plan does not write.*`)
			c.Assert(sql, qt.Equals, "")
		})
	}
}
