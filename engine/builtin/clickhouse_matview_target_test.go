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

// TestRenderSQL_ClickHouseMaterializedViewInnerStorage_HappyPath creates a view
// with the storage it states, its clauses in the order the server stores them
// and a primary key only where it is not the sorting key. A view that states
// none is created with the default.
func TestRenderSQL_ClickHouseMaterializedViewInnerStorage_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		facets schemaext.Facets
		want   string
	}{
		{"no storage stated", schemaext.Facets{}, "ENGINE = MergeTree ORDER BY tuple()"},
		{
			"a replicated engine",
			targetFacets(&chschema.DesiredViewStorage{Inner: &chschema.InnerStorage{Engine: "ReplicatedMergeTree", OrderBy: "c", PrimaryKey: "c"}}),
			"ENGINE = ReplicatedMergeTree ORDER BY c",
		},
		{
			"every clause, after a refresh schedule",
			targetFacets(
				&chschema.DesiredRefresh{Schedule: chschema.Schedule{Mode: "EVERY", Interval: "1 HOUR"}},
				&chschema.DesiredViewStorage{Inner: &chschema.InnerStorage{
					Engine: "ReplacingMergeTree(ver)", OrderBy: "(c, d)", PrimaryKey: "c", PartitionBy: "toYYYYMM(d)",
					SampleBy: "c", TTL: "d + toIntervalDay(1)", Settings: "index_granularity = 4096",
				}},
			),
			"REFRESH EVERY 1 HOUR ENGINE = ReplacingMergeTree(ver) PARTITION BY toYYYYMM(d) PRIMARY KEY c ORDER BY (c, d) " +
				"SAMPLE BY c TTL d + toIntervalDay(1) SETTINGS index_granularity = 4096",
		},
		{
			"a column list, after a refresh schedule",
			targetFacets(
				&chschema.DesiredRefresh{Schedule: chschema.Schedule{Mode: "EVERY", Interval: "1 HOUR"}},
				&chschema.DesiredViewStorage{Inner: &chschema.InnerStorage{Columns: "`c` Int32, `d` String", Engine: "MergeTree", OrderBy: "c", PrimaryKey: "c"}},
			),
			"REFRESH EVERY 1 HOUR (`c` Int32, `d` String) ENGINE = MergeTree ORDER BY c",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			node := ast.NewCreateMaterializedView("mv").SetBody("SELECT count() AS c FROM src")
			node.Facets = test.facets

			sql, err := builtin.RenderSQL(platform.ClickHouse, node)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, "CREATE MATERIALIZED VIEW `mv` "+test.want+" AS\nSELECT count() AS c FROM src\n;\n")
		})
	}
}

// TestRenderSQL_ClickHouseMaterializedViewInnerStorage_FailurePath refuses for
// a view's own table what the renderer refuses for a table, and names the view.
func TestRenderSQL_ClickHouseMaterializedViewInnerStorage_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		inner chschema.InnerStorage
		want  string
	}{
		{"a MySQL engine", chschema.InnerStorage{Engine: "InnoDB"}, `(?s).*materialized view "mv" declares engine "InnoDB", which names a MySQL-family storage engine.*`},
		{"no sorting key", chschema.InnerStorage{Engine: "MergeTree"}, `(?s).*materialized view "mv" uses engine MergeTree which requires ORDER BY.*`},
		{
			"a primary key that is no prefix of the sorting key",
			chschema.InnerStorage{Engine: "MergeTree", OrderBy: "(c, d)", PrimaryKey: "d"},
			`(?s).*materialized view "mv" PRIMARY KEY must be a prefix of ORDER BY.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			node := ast.NewCreateMaterializedView("mv").SetBody("SELECT count() AS c FROM src")
			node.Facets = targetFacets(&chschema.DesiredViewStorage{Inner: &test.inner})

			sql, err := builtin.RenderSQL(platform.ClickHouse, node)

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(sql, qt.Equals, "")
		})
	}
}
