package clickhouse_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/config/projectconfig"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/chpolicy"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func TestDistributedSkippingIndexPlan(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	config, err := projectconfig.ParseAtlasWithOptions([]byte(`
diff "clickhouse" {
 cluster { name="prod" }
 materialize_index=true
}
env "dev" { url="clickhouse://localhost/app" }
`), "atlas.hcl", projectconfig.AtlasLoadOptions{EnvName: "dev"})
	c.Assert(err, qt.IsNil)
	ctx := atlasschema.ProjectDiffPolicy(config).PlanningContext(t.Context(), nil)
	desired := indexedSource(schemamodel.Index{Overrides: map[string]map[string]string{"clickhouse": {"type": "minmax", "granularity": "4"}}})
	diff, err := schemadiff.CompareWithDialect(ctx, desired, withoutSkippingIndex(), "clickhouse", runtime)
	c.Assert(err, qt.IsNil)
	statements, err := planner.GenerateSchemaDiffSQLStatements(ctx, runtime, diff, "clickhouse")
	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.HasLen, 2)
	c.Assert(statements[0], qt.Contains, "ON CLUSTER 'prod' ADD INDEX")
	c.Assert(statements[1], qt.Contains, "ON CLUSTER 'prod' MATERIALIZE INDEX")
	chpolicy.RecordDatabase(ctx, "app", "Replicated", true)
	local, err := planner.GenerateSchemaDiffSQLStatements(ctx, runtime, diff, "clickhouse")
	c.Assert(err, qt.IsNil)
	c.Assert(local[0], qt.Not(qt.Contains), "ON CLUSTER")
	c.Assert(local[1], qt.Not(qt.Contains), "ON CLUSTER")
}
