package clickhouse_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/generator"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// assumedEvents reads a schema file that declares the table of
// [assumedCatalog] with the given elements after its columns.
func assumedEvents(c *qt.C, elements string) *schemamodel.Database {
	c.Helper()
	sql := "CREATE TABLE events (id UInt64, payload String" + elements + ") ENGINE = MergeTree ORDER BY id;"
	source, _, err := sqlschema.ReadWith(c.Context(), []byte(sql), "clickhouse", nil, sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	c.Assert(err, qt.IsNil)
	return &source
}

// assumedCatalog is the table with the given ASSUME constraints.
func assumedCatalog(held ...catalog.Assumption) *catalog.Database {
	current := indexedCatalog(&chschema.ObservedIndex{IndexType: "minmax", Granularity: 1})
	current.Indexes = nil
	current.Tables[0].Assumptions = held
	return current
}

const assumedNote = "-- CLICKHOUSE: no row of events is checked against the ASSUME constraint p; the query optimizer takes it as true\n"

func TestTableAssumptionChanges(t *testing.T) {
	for _, tc := range []struct {
		name        string
		declaration string
		held        []catalog.Assumption
		stated      bool
		want        []string
		unmanaged   int
	}{
		{
			name: "new", declaration: ", CONSTRAINT p ASSUME id > 0",
			want: []string{assumedNote + "ALTER TABLE `events` ADD CONSTRAINT `p` ASSUME (id > 0)"},
		},
		{
			name: "the spelling of the server", declaration: ", CONSTRAINT p ASSUME id > 0 or id in (1,2)",
			held: []catalog.Assumption{{Name: "p", Expression: "((id > 0) OR (id IN (1, 2)))"}}, want: make([]string, 0),
		},
		{
			name: "changed", declaration: ", CONSTRAINT p ASSUME id > 1", held: []catalog.Assumption{{Name: "p", Expression: "id > 0"}},
			want: []string{"ALTER TABLE `events` DROP CONSTRAINT `p`", assumedNote + "ALTER TABLE `events` ADD CONSTRAINT `p` ASSUME (id > 1)"},
		},
		{
			name: "over a new column", declaration: ", n UInt64, CONSTRAINT p ASSUME n > 0", held: []catalog.Assumption{{Name: "p", Expression: "id > 0"}},
			want: []string{"ALTER TABLE `events` DROP CONSTRAINT `p`", "ALTER TABLE `events` ADD COLUMN `n` UInt64",
				assumedNote + "ALTER TABLE `events` ADD CONSTRAINT `p` ASSUME (n > 0)"},
		},
		{
			name: "one left out of a declared set", declaration: ", CONSTRAINT p ASSUME id > 0",
			held: []catalog.Assumption{{Name: "p", Expression: "id > 0"}, {Name: "q", Expression: "id > 5"}},
			want: []string{"ALTER TABLE `events` DROP CONSTRAINT `q`"},
		},
		{
			name: "a stated empty set", held: []catalog.Assumption{{Name: "p", Expression: "id > 0"}}, stated: true,
			want: []string{"ALTER TABLE `events` DROP CONSTRAINT `p`"},
		},
		{name: "no set declared", held: []catalog.Assumption{{Name: "p", Expression: "id > 0"}}, want: make([]string, 0), unmanaged: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			source := assumedEvents(c, tc.declaration)
			source.Tables[0].AssumptionsStated = tc.stated

			diff, err := schemadiff.CompareWithDialect(t.Context(), source, assumedCatalog(tc.held...), "clickhouse", builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.UnmanagedFeatures, qt.HasLen, tc.unmanaged)
			statements, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), builtintest.Runtime(), diff, "clickhouse")
			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, tc.want)
		})
	}
}

// A CHECK the file declares takes the name of an ASSUME constraint it does not
// state. The server has one name for both, so the kept constraint goes first.
func TestTableAssumptionGivesItsNameToACheck(t *testing.T) {
	c := qt.New(t)
	source := assumedEvents(c, ", CONSTRAINT p CHECK id > 0")

	diff, err := schemadiff.CompareWithDialect(t.Context(), source, assumedCatalog(catalog.Assumption{Name: "p", Expression: "id > 0"}), "clickhouse", builtintest.Runtime())

	c.Assert(err, qt.IsNil)
	statements, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), builtintest.Runtime(), diff, "clickhouse")
	c.Assert(err, qt.IsNil)
	drop := slices.Index(statements, "ALTER TABLE `events` DROP CONSTRAINT `p`")
	add := slices.IndexFunc(statements, func(statement string) bool {
		return strings.Contains(statement, "ALTER TABLE `events` ADD CONSTRAINT `p` CHECK (id > 0)")
	})
	c.Assert(drop >= 0 && drop < add, qt.IsTrue, qt.Commentf("%q", statements))
}

// The rollback of a changed constraint puts the one the database had back.
func TestRollbackAssumptionReplacement(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	source := assumedEvents(c, ", CONSTRAINT p ASSUME id > 1")
	current := assumedCatalog(catalog.Assumption{Name: "p", Expression: "id > 0"})
	diff, err := schemadiff.CompareWithDialect(t.Context(), source, current, "clickhouse", runtime)
	c.Assert(err, qt.IsNil)

	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: source, CurrentSchema: current, Dialect: "clickhouse",
	})

	c.Assert(err, qt.IsNil)
	reverse, err := builtin.RenderSQL("clickhouse", plan.Reverse.Nodes...)
	c.Assert(err, qt.IsNil)
	c.Assert(reverse, qt.Contains, "ALTER TABLE `events` DROP CONSTRAINT `p`;")
	c.Assert(reverse, qt.Contains, "ADD CONSTRAINT `p` ASSUME (id > 0);")
}

// A target without ASSUME constraints refuses a declared one by name, in the
// validation that precedes a render and a plan.
func TestAssumptionOnAnotherTarget_FailurePath(t *testing.T) {
	for _, dialect := range []string{"cockroachdb", "mariadb", "mysql", "oracle", "postgres", "sqlite", "sqlserver", "yugabytedb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			desired := &schemamodel.Database{
				Tables:      []schemamodel.Table{{StructName: "T", Name: "t"}},
				Fields:      []schemamodel.Field{{StructName: "T", Name: "id", Type: "INTEGER"}},
				Constraints: []schemamodel.Constraint{{StructName: "T", Name: "positive", Type: "ASSUME", CheckExpression: "id > 0"}},
			}
			schemamodel.Finalize(desired)

			err := schemadiff.ValidateDesiredSchema(t.Context(), builtintest.Runtime(), desired, catalog.ServerInfo{Dialect: dialect})

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `.*`+dialect+`: constraint "positive" on table "t" is an ASSUME constraint, which only ClickHouse has.*`)
		})
	}
}
