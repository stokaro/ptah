package postgres_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/engine/builtin/internal/dialects/postgres"
)

func TestDiffStatementClausesMaterializedQuery(t *testing.T) {
	for _, tc := range []struct {
		name, query, contains string
	}{
		{"query", "SELECT 1 AS n", "SELECT 1 AS n\nWITH NO DATA"},
		{"trailing comment", "SELECT 1 AS n -- WITH NO DATA", "-- WITH NO DATA\nWITH NO DATA"},
		{"terminated", "SELECT 1 AS n; /* end */", "SELECT 1 AS n\nWITH NO DATA"},
		{"existing", "SELECT 1 AS n WITH /* delay */ NO DATA", "WITH /* delay */ NO DATA"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			sql, err := postgres.NewWithCapabilities(capability.Postgres17(), platform.Postgres).Render(&ast.CreateMaterializedViewNode{Name: "m", Body: tc.query, WithNoData: true})
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, tc.contains)
			c.Assert(strings.Count(sql, "\nWITH NO DATA"), qt.Equals, strings.Count(tc.contains, "\nWITH NO DATA"))
		})
	}
}

func TestDiffStatementClausesMaterializedQueryFailurePath(t *testing.T) {
	for _, tc := range []struct {
		name, query, refusal string
	}{
		{"conflicting", "SELECT 1 AS n WITH DATA", "diff.materialized.with_no_data conflicts"},
		{"extra statement", "SELECT 1 AS n; SELECT 2", "diff.materialized.with_no_data requires a single query"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := postgres.NewWithCapabilities(capability.Postgres17(), platform.Postgres).Render(&ast.CreateMaterializedViewNode{Name: "m", Body: tc.query, WithNoData: true})
			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Contains, tc.refusal)
		})
	}
}
