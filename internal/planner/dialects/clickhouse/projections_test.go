package clickhouse_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/generator"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func TestRollbackProjectionReplacement(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	source, _, err := sqlschema.ReadWith(t.Context(), []byte("CREATE TABLE events (id UInt64, payload String, PROJECTION p (SELECT payload ORDER BY payload)) ENGINE = MergeTree ORDER BY id;"), "clickhouse", nil, sqlschema.Options{Owners: runtime.SQL()})
	c.Assert(err, qt.IsNil)
	current := indexedCatalog(&chschema.ObservedIndex{IndexType: "minmax", Granularity: 1})
	current.Indexes = nil
	current.Tables[0].Projections = []catalog.Projection{{Name: "p", Definition: "(SELECT id ORDER BY id)"}}
	diff, err := schemadiff.CompareWithDialect(t.Context(), &source, current, "clickhouse", runtime)
	c.Assert(err, qt.IsNil)
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{Runtime: runtime, Diff: diff, DesiredSchema: &source, CurrentSchema: current, Dialect: "clickhouse"})
	c.Assert(err, qt.IsNil)
	reverse, err := builtin.RenderSQL("clickhouse", plan.Reverse.Nodes...)
	c.Assert(err, qt.IsNil)
	c.Assert(reverse, qt.Contains, "ADD PROJECTION `p` (SELECT id ORDER BY id)")
	c.Assert(reverse, qt.Contains, "MATERIALIZE PROJECTION `p`")
}

func TestTableProjectionChanges(t *testing.T) {
	for _, tc := range []struct {
		name        string
		declaration string
		held        []catalog.Projection
		empty       bool
		want        []string
		unmanaged   int
	}{
		{"new", ", PROJECTION p (SELECT payload ORDER BY payload)", nil, false, []string{"ALTER TABLE `events` ADD PROJECTION `p` (SELECT payload ORDER BY payload)", "ALTER TABLE `events` MATERIALIZE PROJECTION `p`"}, 0},
		{"same", ", PROJECTION p (select payload order by payload)", []catalog.Projection{{Name: "p", Definition: "(\n SELECT `payload`\n ORDER BY `payload`\n)"}}, false, make([]string, 0), 0},
		{"changed", ", PROJECTION p (SELECT payload ORDER BY payload)", []catalog.Projection{{Name: "p", Definition: "(SELECT id ORDER BY id)"}}, false, []string{"ALTER TABLE `events` DROP PROJECTION `p`", "ALTER TABLE `events` ADD PROJECTION `p` (SELECT payload ORDER BY payload)", "ALTER TABLE `events` MATERIALIZE PROJECTION `p`"}, 0},
		{"removed", "", []catalog.Projection{{Name: "p", Definition: "(SELECT id ORDER BY id)"}}, true, []string{"ALTER TABLE `events` DROP PROJECTION `p`"}, 0},
		{"unstated", "", []catalog.Projection{{Name: "p", Definition: "(SELECT id ORDER BY id)"}}, false, make([]string, 0), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			sql := "CREATE TABLE events (id UInt64, payload String" + tc.declaration + ") ENGINE = MergeTree ORDER BY id;"
			source, _, err := sqlschema.ReadWith(t.Context(), []byte(sql), "clickhouse", nil, sqlschema.Options{Owners: runtime.SQL()})
			c.Assert(err, qt.IsNil)
			source.Tables[0].ProjectionsStated = tc.empty
			current := indexedCatalog(&chschema.ObservedIndex{IndexType: "minmax", Granularity: 1})
			current.Indexes = nil
			current.Tables[0].Projections = tc.held
			diff, err := schemadiff.CompareWithDialect(t.Context(), &source, current, "clickhouse", runtime)
			c.Assert(err, qt.IsNil)
			c.Assert(diff.UnmanagedFeatures, qt.HasLen, tc.unmanaged)
			statements, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, "clickhouse")
			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, tc.want)
		})
	}
}
