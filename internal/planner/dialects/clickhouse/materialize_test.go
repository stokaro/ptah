package clickhouse_test

import (
	"bytes"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/chpolicy"
	"ptah.run/migration/generator"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func TestMaterializeSkippingIndex(t *testing.T) {
	for _, tc := range []struct {
		name    string
		current *catalog.Database
	}{
		{"new", withoutSkippingIndex()},
		{"changed settings", indexedCatalog(&chschema.ObservedIndex{IndexType: "minmax", Granularity: 1})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			source := indexedSource(schemamodel.Index{Overrides: map[string]map[string]string{"clickhouse": {"type": "set(100)", "granularity": "4"}}})
			diff, err := schemadiff.CompareWithDialect(t.Context(), source, tc.current, "clickhouse", runtime)
			c.Assert(err, qt.IsNil)
			var warnings bytes.Buffer
			ctx := chpolicy.WithOptions(t.Context(), chpolicy.Options{Diagnostics: &warnings})
			statements, err := planner.GenerateSchemaDiffSQLStatements(ctx, runtime, diff, "clickhouse")
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(statements, "\n"), qt.Not(qt.Contains), "MATERIALIZE INDEX")
			const mutation = "ALTER TABLE `events` MATERIALIZE INDEX `idx_payload`"
			c.Assert(warnings.String(), qt.Contains, mutation)
			ctx = chpolicy.WithOptions(t.Context(), chpolicy.Options{MaterializeIndex: true})
			statements, err = planner.GenerateSchemaDiffSQLStatements(ctx, runtime, diff, "clickhouse")
			c.Assert(err, qt.IsNil)
			c.Assert(statements[len(statements)-1], qt.Equals, mutation)
			plan, err := generator.PlanBidirectionalSchemaDiff(ctx, generator.BidirectionalSchemaPlanOptions{Runtime: runtime, Diff: diff, DesiredSchema: source, CurrentSchema: tc.current, Dialect: "clickhouse"})
			c.Assert(err, qt.IsNil)
			sql, err := builtin.RenderSQL("clickhouse", plan.Forward.Nodes...)
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Count(sql, mutation), qt.Equals, 1)
		})
	}
}

func withoutSkippingIndex() *catalog.Database {
	current := indexedCatalog(&chschema.ObservedIndex{IndexType: "minmax", Granularity: 1})
	current.Indexes = nil
	return current
}

func TestMaterializeSkipsNewTable(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	source := indexedSource(schemamodel.Index{Overrides: map[string]map[string]string{"clickhouse": {"type": "minmax", "granularity": "4"}}})
	source.Fields[0].Primary = true
	diff, err := schemadiff.CompareWithDialect(t.Context(), source, &catalog.Database{}, "clickhouse", runtime)
	c.Assert(err, qt.IsNil)
	ctx := chpolicy.WithOptions(t.Context(), chpolicy.Options{MaterializeIndex: true})
	statements, err := planner.GenerateSchemaDiffSQLStatements(ctx, runtime, diff, "clickhouse")
	c.Assert(err, qt.IsNil)
	sql := strings.Join(statements, "\n")
	c.Assert(sql, qt.Contains, "CREATE TABLE")
	c.Assert(sql, qt.Contains, "ADD INDEX")
	c.Assert(sql, qt.Not(qt.Contains), "MATERIALIZE INDEX")
}
