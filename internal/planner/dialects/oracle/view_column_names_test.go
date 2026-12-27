package oracle_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	oracleplanner "ptah.run/internal/planner/dialects/oracle"
)

func addedView(body string) *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{ViewsAdded: difftypes.ViewChanges{{Name: "V", Body: body}}}
}

func changedView(body string) *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{ViewsModified: []difftypes.ViewDiff{{ViewName: "V", Desired: schemamodel.View{Name: "V", Body: body}}}}
}

func addedMaterializedView(body string) *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{MaterializedViewsAdded: difftypes.MaterializedViewChanges{{Name: "V", Body: body}}}
}

// TestPlanner_RefusesAViewWithoutColumnNames refuses each query Oracle 23.26.4
// answered ORA-00998 or ORA-00957 for.
func TestPlanner_RefusesAViewWithoutColumnNames(t *testing.T) {
	const advice = "; state the column list of the view, as in CREATE VIEW V \\(...\\) AS, or give each expression an alias"
	tests := []struct {
		name string
		diff *difftypes.SchemaDiff
		want string
	}{
		{name: "an expression", diff: addedView("SELECT a, COUNT(*) FROM t GROUP BY a"),
			want: `view V: column 2 of its query, COUNT\(\*\), has no name, and the server answers ORA-00998: .*` + advice},
		{name: "a replaced view", diff: changedView("WITH w AS (SELECT a FROM t) SELECT a +\n 1 FROM w"), want: `view V: column 1 of its query, a \+ 1, has no name, .*`},
		{name: "a word that is an expression", diff: addedView("SELECT a, sysdate FROM t"), want: "view V: column 2 of its query, sysdate, has no name, .*"},
		{name: "one name for two columns", diff: addedView("SELECT a, b AS A FROM t"),
			want: "view V: columns 1 and 2 of its query are both named A, and the server answers ORA-00957: .*" + advice},
		{name: "a column in quotes", diff: addedView(`SELECT (t."c d"), "c d" FROM t`), want: "view V: columns 1 and 2 of its query are both named c d, .*"},
		{name: "a materialized view", diff: addedMaterializedView("SELECT a, b a FROM t"), want: "materialized view V: columns 1 and 2 .* CREATE MATERIALIZED VIEW V .*"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			nodes, err := oracleplanner.New().GenerateMigrationAST(c.Context(), must.Must(builtin.New()), test.diff)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(nodes, qt.IsNil)
		})
	}
}

// TestPlanner_PlansAViewWhoseColumnsHaveNames plans each query Oracle 23.26.4
// took, and one whose select list only the server can read.
func TestPlanner_PlansAViewWhoseColumnsHaveNames(t *testing.T) {
	tests := []struct {
		name string
		diff *difftypes.SchemaDiff
	}{
		{name: "columns and aliases", diff: addedView(`SELECT a, (b), +c, a + 1 AS d, COUNT(*) OVER () "a" FROM t`)},
		{name: "a number sign in a name", diff: addedView("SELECT id, x#y, t.x#y z FROM t")},
		{name: "an alias right behind an expression", diff: addedView(`SELECT COUNT(*)n, COUNT(*)"M", 1o FROM t`)},
		{name: "UNIQUE", diff: addedView("SELECT UNIQUE(a) FROM t")},
		{name: "a text it cannot decide", diff: addedView("SELECT CONNECT_BY_ROOT a, a FROM t CONNECT BY PRIOR a = b")},
		{name: "a second branch", diff: addedView("SELECT a FROM t UNION SELECT b + 1 FROM t")},
		{name: "steps into a document", diff: addedView("SELECT t.js.a.x, t.js.b.x, t.js.c[0] FROM t t")},
		{name: "a star", diff: addedView("SELECT t.*, a FROM t")},
		{name: "an expression of a materialized view", diff: addedMaterializedView("SELECT a, COUNT(*), SYSDATE FROM t GROUP BY a")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			nodes, err := oracleplanner.New().GenerateMigrationAST(c.Context(), must.Must(builtin.New()), test.diff)
			c.Assert(err, qt.IsNil)
			c.Assert(nodes, qt.HasLen, 1)
		})
	}
}
