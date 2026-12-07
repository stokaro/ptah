package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
)

// targetFacets binds a view's target table to the clickhouse target, as
// source decoding does.
func targetFacets(values ...schemaext.Value) schemaext.Facets {
	facets := must.Must(schemaext.NewFacets(values...))
	for _, kind := range facets.Kinds() {
		facets = must.Must(facets.WithTargetScope(kind, platform.ClickHouse))
	}
	return facets
}

// TestRenderSQL_ClickHouseMaterializedViewTarget_HappyPath creates a view that
// sends its rows to a table with TO and no storage clause of its own. ClickHouse
// refuses both in one statement: measured on 26.11, CREATE MATERIALIZED VIEW mv
// TO dst ENGINE = MergeTree ORDER BY tuple() AS ... is answered Code: 62, you
// can't declare both 'TO [db].[table]' and 'ENGINE'. A refresh schedule goes
// before TO, where the server prints it (stokaro/ptah#7109).
func TestRenderSQL_ClickHouseMaterializedViewTarget_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		facets schemaext.Facets
		want   string
	}{
		{
			name:   "a table of the view's database",
			facets: targetFacets(&chschema.DesiredViewStorage{ViewTarget: chschema.ViewTarget{Table: "dst"}}),
			want:   "CREATE MATERIALIZED VIEW `mv` TO `dst` AS\nSELECT count() AS c FROM src\n;\n",
		},
		{
			name:   "a table of another database, quoted",
			facets: targetFacets(&chschema.DesiredViewStorage{ViewTarget: chschema.ViewTarget{Schema: "archive", Table: "my`dst"}}),
			want:   "CREATE MATERIALIZED VIEW `mv` TO `archive`.`my``dst` AS\nSELECT count() AS c FROM src\n;\n",
		},
		{
			name: "after a refresh schedule",
			facets: targetFacets(
				&chschema.DesiredRefresh{Schedule: chschema.Schedule{Mode: "EVERY", Interval: "1 HOUR"}},
				&chschema.DesiredViewStorage{ViewTarget: chschema.ViewTarget{Table: "dst"}},
			),
			want: "CREATE MATERIALIZED VIEW `mv` REFRESH EVERY 1 HOUR TO `dst` AS\nSELECT count() AS c FROM src\n;\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			node := ast.NewCreateMaterializedView("mv").SetBody("SELECT count() AS c FROM src")
			node.Facets = test.facets

			sql, err := builtin.RenderSQL(platform.ClickHouse, node)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, test.want)
		})
	}
}

// TestRenderSQL_ClickHouseMaterializedViewTarget_FailurePath refuses a target
// that names no table rather than create the view with storage of its own,
// which would keep its rows away from the table the author named.
func TestRenderSQL_ClickHouseMaterializedViewTarget_FailurePath(t *testing.T) {
	c := qt.New(t)
	node := ast.NewCreateMaterializedView("mv").SetBody("SELECT count() AS c FROM src")
	node.Facets = targetFacets(&chschema.DesiredViewStorage{ViewTarget: chschema.ViewTarget{Schema: "archive"}})

	sql, err := builtin.RenderSQL(platform.ClickHouse, node)

	c.Assert(err, qt.ErrorMatches, `(?s)desired model "ptah.run/clickhouse/view-storage": invalid feature value: a ClickHouse materialized view target requires a table`)
	c.Assert(sql, qt.Equals, "")
}
