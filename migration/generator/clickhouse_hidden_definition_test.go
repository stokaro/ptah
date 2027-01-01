package generator_test

import (
	"bytes"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/chsecret"
	"ptah.run/internal/rundiag"
	"ptah.run/migration/generator"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// hiddenViews is a read of a server that hides a part of the query of each view:
// the credential of s3(), and what encrypt() reads. A materialized view writes to
// a table.
func hiddenViews() *catalog.Database {
	return &catalog.Database{
		Views: []catalog.View{
			{Name: "changed", Body: "SELECT id FROM s3('http://h/x.csv', 'AKIA', '[HIDDEN]', 'CSV', 'id UInt64')"},
			{Name: "dropped", Body: "SELECT encrypt('aes-128-ecb', '[HIDDEN]') AS e FROM t"},
			{Name: "same", Body: "SELECT decrypt('aes-128-ecb', '[HIDDEN]') AS d FROM t"},
		},
	}
}

// TestClickHouseRollbackOfAHiddenQuery plans a change of one view, the removal of
// another and none for the third. The rollback writes none of the hidden queries
// and says so for the two that change, in the file and on the run's stream.
func TestClickHouseRollbackOfAHiddenQuery(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	current := hiddenViews()
	desired := &schemamodel.Database{Views: []schemamodel.View{
		{Name: "changed", Body: "SELECT id AS k FROM s3('http://h/x.csv', 'AKIA', 'S3cret', 'CSV', 'id UInt64')"},
		{Name: "same", Body: "SELECT decrypt('aes-128-ecb', s, 'key') AS d FROM t"},
	}}
	diff := must.Must(schemadiff.CompareWithDialect(t.Context(), desired, current, "clickhouse", runtime))
	var stream bytes.Buffer
	ctx := rundiag.With(t.Context(), rundiag.New(rundiag.Options{Stream: &stream}))

	plan, err := generator.PlanBidirectionalSchemaDiff(ctx, generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: "clickhouse",
	})

	c.Assert(err, qt.IsNil)
	up := must.Must(builtin.RenderSQL("clickhouse", plan.Forward.Nodes...))
	c.Assert(statementHeads(up), qt.DeepEquals, []string{"CREATE OR REPLACE VIEW `changed` AS", "DROP VIEW IF EXISTS `dropped`"})
	down := must.Must(builtin.RenderSQL("clickhouse", plan.Reverse.Nodes...))
	c.Assert(statementHeads(down), qt.HasLen, 0)
	c.Assert(down, qt.Not(qt.Contains), chsecret.Hidden)
	const changed = "this rollback does not restore view changed: ClickHouse hides a part of the query it had, so restore the view by hand"
	const dropped = "this rollback does not create again view dropped: ClickHouse hides a part of the query it had, so restore the view by hand"
	c.Assert(down, qt.Contains, "-- WARNING: "+changed+"\n")
	c.Assert(down, qt.Contains, "-- WARNING: "+dropped+"\n")
	c.Assert(stream.String(), qt.Equals, "warning: "+changed+"\nwarning: "+dropped+"\n")
}

// TestClickHouseRollbackOfAHiddenColumnAndTable plans the removal of a column and
// of a table whose definitions the server returns with a part hidden, beside a
// change it can take back. The rollback holds the last alone, and names the others.
func TestClickHouseRollbackOfAHiddenColumnAndTable(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	current := hiddenColumnTables(runtime)
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "kept", StructName: "Kept", Engine: "MergeTree"}},
		Fields: []schemamodel.Field{
			{Name: "id", StructName: "Kept", Type: "UInt64", Primary: true},
			{Name: "z", StructName: "Kept", Type: "Int32"},
		},
	}
	diff := must.Must(schemadiff.CompareWithDialect(t.Context(), desired, current, "clickhouse", runtime))

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: "clickhouse",
	})

	c.Assert(err, qt.IsNil)
	down := must.Must(builtin.RenderSQL("clickhouse", plan.Reverse.Nodes...))
	c.Assert(statementHeads(down), qt.DeepEquals, []string{"ALTER TABLE `kept` DROP COLUMN `z`"})
	c.Assert(down, qt.Not(qt.Contains), chsecret.Hidden)
	for _, table := range []string{"kept", "gone"} {
		c.Assert(down, qt.Contains, "-- WARNING: this rollback does not restore a definition of table "+table+
			": ClickHouse hides a part of it, so restore it by hand\n")
	}
}

// TestClickHousePlanRefusesAMaskedDefinition plans a view and a table that a
// declaration read from another server holds with the server's mark in place of the
// credential. A plan that would create them is refused by name.
func TestClickHousePlanRefusesAMaskedDefinition(t *testing.T) {
	for _, test := range []struct {
		name, object string
		desired      *schemamodel.Database
	}{
		{name: "a view", object: "view changed", desired: &schemamodel.Database{Views: []schemamodel.View{{Name: "changed", Body: hiddenViews().Views[0].Body}}}},
		{name: "a table", object: "table pg", desired: &schemamodel.Database{
			Tables: []schemamodel.Table{{Name: "pg", StructName: "PG", Engine: "PostgreSQL('h:1', 'db', 't', 'u', '[HIDDEN]')"}},
			Fields: []schemamodel.Field{{Name: "id", StructName: "PG", Type: "Int32"}},
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := builtintest.Runtime()
			diff := must.Must(schemadiff.CompareWithDialect(t.Context(), test.desired, &catalog.Database{}, "clickhouse", runtime))

			statements, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, "clickhouse")

			c.Assert(err, qt.ErrorIs, chsecret.ErrMasked)
			c.Assert(err, qt.ErrorMatches, `.*: `+test.object+`; .*`)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// A view with an incomplete definition that still has a reverse step must
// block generation. Only a step replaced by a manual restoration note is safe.
func TestClickHouseIncompleteViewRollback_FailurePath(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	current := &catalog.Database{
		Views:            []catalog.View{{Name: "v", Body: "SELECT 1 AS c"}},
		UnmodeledObjects: []catalog.UnmodeledObject{{Kind: "view", Name: "v", DefinitionIncomplete: true, Reason: "incomplete query"}},
	}
	desired := &schemamodel.Database{}
	diff := must.Must(schemadiff.CompareWithDialect(t.Context(), desired, current, "clickhouse", runtime))

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Dialect: "clickhouse", Diff: diff, DesiredSchema: desired, CurrentSchema: current,
	})

	c.Assert(plan, qt.IsNil)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, ".*cannot plan the rollback of view v: incomplete query")
}

func hiddenColumnTables(runtime *engine.Runtime) *catalog.Database {
	storage := must.Must(schemaext.NewFacets(&chschema.ObservedTable{Engine: "MergeTree", OrderBy: "id", PrimaryKey: "id"}))
	id := catalog.Column{Name: "id", DataType: "UInt64", UDTName: "UInt64", IsNullable: "NO", IsPrimaryKey: true}
	sealed := catalog.Column{Name: "e", DataType: "String", UDTName: "String", IsNullable: "NO", ColumnDefault: new("encrypt('aes-128-ecb', '[HIDDEN]')")}
	current := &catalog.Database{Tables: []catalog.Table{
		{Name: "kept", Type: "TABLE", Columns: []catalog.Column{id, sealed}, Facets: storage},
		{Name: "gone", Type: "TABLE", Columns: []catalog.Column{id, sealed}, Facets: storage},
	}}
	models := runtime.Codecs().Definitions()
	model := models[slices.IndexFunc(models, func(v schemaext.CodecIdentity) bool {
		return v.Kind == chschema.TableKind && v.Representation == schemaext.Observed
	})]
	current.FeatureCoverage = must.Must(schemaext.NewCoverage(schemaext.Observed, []schemaext.KindCoverage{
		{Model: model, Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Complete})},
	}, nil))
	return current
}

// A reverse rebuild needs its CREATE before it can copy rows and swap tables.
// A manual restoration note cannot stand in for that creation.
func TestClickHouseRollbackRefusesAMaskedRebuild_FailurePath(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	current := hiddenColumnTables(runtime)
	current.Tables = current.Tables[:1]
	storage := (&chschema.ObservedTable{Engine: "ReplacingMergeTree", OrderBy: "id", PrimaryKey: "id"}).Desired()
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "kept", StructName: "Kept", Facets: must.Must(schemaext.NewFacets(storage))}},
		Fields: []schemamodel.Field{
			{Name: "id", StructName: "Kept", Type: "UInt64", Primary: true},
			{Name: "e", StructName: "Kept", Type: "String"},
		},
	}
	diff := must.Must(schemadiff.CompareWithDialect(t.Context(), desired, current, "clickhouse", runtime))

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: "clickhouse",
		Policy: generator.BidirectionalPlanPolicy{AllowTableRebuild: true},
	})

	c.Assert(err, qt.ErrorIs, chsecret.ErrMasked)
	c.Assert(err, qt.ErrorMatches, ".*rebuild.*ptah_rebuild_kept.*")
	c.Assert(plan, qt.IsNil)
}
