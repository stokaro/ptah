package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// planArrowChange compares the schema before declares with the one after
// declares on PostgreSQL and plans both directions.
func planArrowChange(c *qt.C, before, after string) *generator.BidirectionalSchemaPlan {
	c.Helper()
	runtime := builtintest.Runtime()
	prior, _, err := sqlschema.Read([]byte(before), platform.Postgres)
	c.Assert(err, qt.IsNil)
	desired, _, err := sqlschema.Read([]byte(after), platform.Postgres)
	c.Assert(err, qt.IsNil)
	current, err := goschematodb.ToDBSchema(c.Context(), &prior, platform.Postgres, runtime)
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDialect(c.Context(), &desired, current, platform.Postgres, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: &desired, CurrentSchema: current, Dialect: platform.Postgres,
	})
	c.Assert(err, qt.IsNil)
	return plan
}

// The rollback of a default that reads a JSON field names the value it gives
// back second, whatever arrows the two values hold, and its SQL gives back the
// default the database held.
func TestPlanBidirectionalSchemaDiff_ReversesADefaultHoldingAnArrow(t *testing.T) {
	tests := []struct {
		name                 string
		before, after        string
		wantChange, wantBack string
		wantSQL              string
	}{
		{name: "both in brackets", before: "('{}'::jsonb -> 'a')", after: "('{}'::jsonb -> 'b')",
			wantChange: "('{}'::jsonb -> 'a') -> ('{}'::jsonb -> 'b')",
			wantBack:   "('{}'::jsonb -> 'b') -> ('{}'::jsonb -> 'a')",
			wantSQL:    `ALTER TABLE "t" ALTER COLUMN "a" SET DEFAULT ('{}'::jsonb -> 'a');`},
		{name: "both bare", before: "jsonb_build_object('a', 1) -> 'a'", after: "jsonb_build_object('a', 1) -> 'b'",
			wantChange: "jsonb_build_object('a', 1) -> 'a' --> jsonb_build_object('a', 1) -> 'b'",
			wantBack:   "jsonb_build_object('a', 1) -> 'b' --> jsonb_build_object('a', 1) -> 'a'",
			wantSQL:    `ALTER TABLE "t" ALTER COLUMN "a" SET DEFAULT jsonb_build_object('a', 1) -> 'a';`},
		{name: "only the new one", before: "jsonb_build_array()", after: "jsonb_build_object('a', 1) -> 'a'",
			wantChange: "jsonb_build_array() -> jsonb_build_object('a', 1) -> 'a'",
			wantBack:   "jsonb_build_object('a', 1) -> 'a' --> jsonb_build_array()",
			wantSQL:    `ALTER TABLE "t" ALTER COLUMN "a" SET DEFAULT jsonb_build_array();`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan := planArrowChange(c,
				"CREATE TABLE t (id INTEGER PRIMARY KEY, a JSONB DEFAULT "+test.before+");",
				"CREATE TABLE t (id INTEGER PRIMARY KEY, a JSONB DEFAULT "+test.after+");",
			)

			forward := plan.Forward.Diff.TablesModified[0].ColumnsModified[0].Changes["default_expr"]
			c.Assert(forward, qt.Equals, test.wantChange)
			reverse := plan.Reverse.Diff.TablesModified[0].ColumnsModified[0].Changes["default_expr"]
			c.Assert(reverse, qt.Equals, test.wantBack)
			sql, err := builtin.RenderSQL(platform.Postgres, plan.Reverse.Nodes...)
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, test.wantSQL)
		})
	}
}

// Every kind of object whose change is a pair of texts is reversed by the same
// rule.
func TestPlanBidirectionalSchemaDiff_ReversesAnArrowInEveryKindOfObject(t *testing.T) {
	const table = "CREATE TABLE t (id INTEGER PRIMARY KEY, doc JSONB);\n"
	change := func(diff *difftypes.SchemaDiff) map[string]string {
		changes := make(map[string]string)
		for _, view := range diff.ViewsModified {
			changes["view"] = view.Changes["body"]
		}
		for _, view := range diff.MaterializedViewsModified {
			changes["materialized view"] = view.Changes["body"]
		}
		for _, function := range diff.FunctionsModified {
			changes["function"] = function.Changes["body"]
		}
		return changes
	}
	c := qt.New(t)
	objects := func(key string) string {
		return table + "CREATE VIEW v AS SELECT doc -> '" + key + "' AS x FROM t;\n" +
			"CREATE MATERIALIZED VIEW m AS SELECT doc -> '" + key + "' AS x FROM t;\n" +
			"CREATE FUNCTION f(doc jsonb) RETURNS jsonb LANGUAGE sql AS $$SELECT doc -> '" + key + "'$$;\n"
	}

	plan := planArrowChange(c, objects("a"), objects("b"))

	c.Assert(change(plan.Forward.Diff), qt.DeepEquals, map[string]string{
		"view":              "SELECT doc -> 'a' AS x FROM t --> SELECT doc -> 'b' AS x FROM t",
		"materialized view": "SELECT doc -> 'a' AS x FROM t --> SELECT doc -> 'b' AS x FROM t",
		"function":          "SELECT doc -> 'a' --> SELECT doc -> 'b'",
	})
	c.Assert(change(plan.Reverse.Diff), qt.DeepEquals, map[string]string{
		"view":              "SELECT doc -> 'b' AS x FROM t --> SELECT doc -> 'a' AS x FROM t",
		"materialized view": "SELECT doc -> 'b' AS x FROM t --> SELECT doc -> 'a' AS x FROM t",
		"function":          "SELECT doc -> 'b' --> SELECT doc -> 'a'",
	})
}

// A diff a caller assembles writes its texts itself. The two sides are read
// back where the arrows of the values stand in brackets or quotes.
func TestPlanBidirectionalSchemaDiff_ReversesATextTheCallerWrote(t *testing.T) {
	tests := []struct{ name, change, want string }{
		{name: "plain values", change: "1 -> 2", want: "2 -> 1"},
		{name: "arrows in brackets", change: "(doc -> 'a') -> (doc -> 'b')", want: "(doc -> 'b') -> (doc -> 'a')"},
		{name: "an arrow in quotes", change: "'a -> b' -> 'c'", want: "'c' -> 'a -> b'"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			field := schemamodel.Field{StructName: "T", Name: "a", Type: "JSONB", DefaultExpr: "2"}
			diff := &difftypes.SchemaDiff{TablesModified: []difftypes.TableDiff{{TableName: "t", ColumnsModified: []difftypes.ColumnDiff{
				{ColumnName: "a", Changes: map[string]string{"default_expr": test.change}, Desired: field},
			}}}}

			plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
				Runtime: builtintest.Runtime(), Diff: diff, Dialect: platform.Postgres,
				DesiredSchema: &schemamodel.Database{Tables: []schemamodel.Table{{StructName: "T", Name: "t"}}, Fields: []schemamodel.Field{field}},
				CurrentSchema: &catalog.Database{Tables: []catalog.Table{{Name: "t", Columns: []catalog.Column{
					{Name: "a", DataType: "jsonb", ColumnDefault: new("1"), IsNullable: "YES"},
				}}}},
			})

			c.Assert(err, qt.IsNil)
			c.Assert(plan.Reverse.Diff.TablesModified[0].ColumnsModified[0].Changes["default_expr"], qt.Equals, test.want)
		})
	}
}
