package clickhouse_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/generator"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func observedStorageCoverage() schemaext.Coverage {
	models := builtintest.Runtime().Codecs().Definitions()
	var kinds []schemaext.KindCoverage
	for _, kind := range []schemaext.Kind{chschema.TableKind, chschema.ColumnKind} {
		model := models[slices.IndexFunc(models, func(v schemaext.CodecIdentity) bool {
			return v.Kind == kind && v.Representation == schemaext.Observed
		})]
		kinds = append(kinds, schemaext.KindCoverage{Model: model, Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Complete})})
	}
	return must.Must(schemaext.NewCoverage(schemaext.Observed, kinds, nil))
}

// A direct planner fixture carries the same complete parent observation as a
// comparison. An empty sorting key keeps these common-column tests independent
// of key mutation restrictions.
func capturedColumnFixture(table schemamodel.Table) difftypes.TableDiff {
	storage := &chschema.ObservedTable{Engine: "MergeTree", OrderBy: "tuple()"}
	table.Facets = must.Must(schemaext.NewFacets(storage.Desired()))
	return difftypes.TableDiff{
		TableName: table.QualifiedName(),
		Desired:   schemacapture.TableDeclaration{Table: table},
		Current:   schemacapture.TableObservation{Table: catalog.Table{Name: table.Name, Schema: table.Schema, Facets: must.Must(schemaext.NewFacets(storage))}, FeatureCoverage: observedStorageCoverage()},
	}
}

func TestTTLColumnReplacementPlansBothDirections(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	before := &chschema.ObservedTable{Engine: "MergeTree", OrderBy: "tuple()", TTL: "old_time + INTERVAL 1 DAY"}
	after := before.Desired()
	after.TTL.Value = "new_time + INTERVAL 7 DAY"
	source := &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "events", StructName: "Event", Facets: must.Must(schemaext.NewFacets(after))}},
		Fields: []schemamodel.Field{{Name: "id", StructName: "Event", Type: "UInt64"}, {Name: "new_time", StructName: "Event", Type: "DateTime"}},
	}
	current := &catalog.Database{FeatureCoverage: observedStorageCoverage(), Tables: []catalog.Table{{
		Name: "events", Facets: must.Must(schemaext.NewFacets(before)),
		Columns: []catalog.Column{{Name: "id", DataType: "UInt64", ColumnType: "UInt64", IsNullable: "NO"}, {Name: "old_time", DataType: "DateTime", ColumnType: "DateTime", IsNullable: "NO"}},
	}}}
	diff, err := schemadiff.CompareWithDialect(t.Context(), source, current, "clickhouse", runtime)
	c.Assert(err, qt.IsNil)
	statements, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, "clickhouse")
	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.DeepEquals, []string{
		"ALTER TABLE `events` ADD COLUMN `new_time` DateTime",
		"ALTER TABLE `events` MODIFY TTL new_time + INTERVAL 7 DAY",
		"ALTER TABLE `events` DROP COLUMN `old_time`",
	})
	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: source, CurrentSchema: current, Dialect: "clickhouse",
	})
	c.Assert(err, qt.IsNil)
	reverse, err := builtin.RenderSQL("clickhouse", plan.Reverse.Nodes...)
	c.Assert(err, qt.IsNil)
	add, ttl, drop := strings.Index(reverse, "ADD COLUMN `old_time`"), strings.Index(reverse, "MODIFY TTL old_time"), strings.Index(reverse, "DROP COLUMN `new_time`")
	c.Assert(add >= 0 && add < ttl && ttl < drop, qt.IsTrue, qt.Commentf("%s", reverse))
	c.Assert(reverse, qt.Contains, "cannot recover rows or values")
	c.Assert(plan.Reverse.Recovery, qt.HasLen, 1)
	c.Assert(current.Tables[0].Facets, qt.DeepEquals, must.Must(schemaext.NewFacets(before)))
}

func TestClickHousePlansDependentsAroundColumnChanges(t *testing.T) {
	const engine = " ENGINE = MergeTree ORDER BY id;"
	for _, test := range []struct {
		name, before, after string
		forward, reverse    []string
	}{
		{
			name:    "an index goes with its column",
			before:  "CREATE TABLE t (id Int32, x String, y String, INDEX idx lower(x) TYPE bloom_filter GRANULARITY 1)" + engine,
			after:   "CREATE TABLE t (id Int32, y String)" + engine,
			forward: []string{"DROP INDEX", "DROP COLUMN"}, reverse: []string{"ADD COLUMN", "ADD INDEX"},
		},
		{
			name:    "an index is replaced while its old column goes away",
			before:  "CREATE TABLE t (id Int32, x String, y String, INDEX idx x TYPE bloom_filter GRANULARITY 1)" + engine,
			after:   "CREATE TABLE t (id Int32, y String, INDEX idx y TYPE bloom_filter GRANULARITY 1)" + engine,
			forward: []string{"DROP INDEX", "DROP COLUMN", "ADD INDEX"}, reverse: []string{"ADD COLUMN", "DROP INDEX", "ADD INDEX"},
		},
		{
			name:    "a TTL is added with its date column",
			before:  "CREATE TABLE t (id Int32, note String)" + engine,
			after:   "CREATE TABLE t (id Int32, note String TTL expires + INTERVAL 1 DAY, expires DateTime)" + engine,
			forward: []string{"ADD COLUMN", "MODIFY COLUMN `note` String TTL"}, reverse: []string{"REMOVE TTL", "DROP COLUMN"},
		},
		{
			name:    "a TTL moves to a replacement date column",
			before:  "CREATE TABLE t (id Int32, note String TTL old_ts + INTERVAL 1 DAY, old_ts DateTime)" + engine,
			after:   "CREATE TABLE t (id Int32, note String TTL new_ts + INTERVAL 1 DAY, new_ts DateTime)" + engine,
			forward: []string{"ADD COLUMN `new_ts`", "String TTL new_ts", "DROP COLUMN `old_ts`"},
			reverse: []string{"ADD COLUMN `old_ts`", "String TTL old_ts", "DROP COLUMN `new_ts`"},
		},
		{
			name:    "a TTL date column changes to DateTime",
			before:  "CREATE TABLE t (id Int32, note String, expires String)" + engine,
			after:   "CREATE TABLE t (id Int32, note String TTL expires + INTERVAL 1 DAY, expires DateTime)" + engine,
			forward: []string{"MODIFY COLUMN `expires` DateTime", "String TTL expires"},
			reverse: []string{"REMOVE TTL", "MODIFY COLUMN `expires` String"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := builtintest.Runtime()
			options := sqlschema.Options{Owners: runtime.SQL()}
			before, _, err := sqlschema.ReadWith(t.Context(), []byte(test.before), "clickhouse", nil, options)
			c.Assert(err, qt.IsNil)
			after, _, err := sqlschema.ReadWith(t.Context(), []byte(test.after), "clickhouse", nil, options)
			c.Assert(err, qt.IsNil)
			for _, direction := range []struct {
				name             string
				desired, current *schemamodel.Database
				want             []string
			}{{"forward", &after, &before, test.forward}, {"reverse", &before, &after, test.reverse}} {
				t.Run(direction.name, func(t *testing.T) {
					c := qt.New(t)
					diff, err := schemadiff.CompareSchemas(c.Context(), direction.desired, direction.current, "clickhouse", runtime)
					c.Assert(err, qt.IsNil)
					statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), runtime, diff, "clickhouse")
					c.Assert(err, qt.IsNil)
					c.Assert(statements, qt.HasLen, len(direction.want))
					for i, statement := range statements {
						c.Assert(statement, qt.Contains, direction.want[i])
					}
				})
			}
		})
	}
}

// sortingKeyFixture is a live table sorted by a, with columns a and u, and a
// declaration that keeps every other storage clause.
func sortingKeyFixture(orderBy string, fields ...schemamodel.Field) (*schemamodel.Database, *catalog.Database) {
	before := &chschema.ObservedTable{Engine: "MergeTree", OrderBy: "a, u", PrimaryKey: "a", Settings: "index_granularity = 8192"}
	after := before.Desired()
	after.OrderBy.Value = orderBy
	source := &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "events", StructName: "Event", Facets: must.Must(schemaext.NewFacets(after))}},
		Fields: append([]schemamodel.Field{{Name: "a", StructName: "Event", Type: "Int32"}}, fields...),
	}
	current := &catalog.Database{FeatureCoverage: observedStorageCoverage(), Tables: []catalog.Table{{
		Name: "events", Facets: must.Must(schemaext.NewFacets(before)),
		Columns: []catalog.Column{{Name: "a", DataType: "Int32", ColumnType: "Int32", IsNullable: "NO", IsPrimaryKey: true}, {Name: "u", DataType: "UInt64", ColumnType: "UInt64", IsNullable: "NO"}},
	}}}
	return source, current
}

// A sorting key that gains a column adds every new column of the table in the
// ALTER TABLE that changes the key, and the reverse drops the expression from
// the key before it drops the columns.
func TestSortingKeyColumnPlansBothDirections(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	source, current := sortingKeyFixture("a, u, k",
		schemamodel.Field{Name: "u", StructName: "Event", Type: "UInt64"},
		schemamodel.Field{Name: "k", StructName: "Event", Type: "Int32", Facets: storageFacets(c, &chschema.DesiredColumn{Codec: "Delta, ZSTD(3)"})},
		schemamodel.Field{Name: "note", StructName: "Event", Type: "String", Nullable: true, Default: "n",
			Facets: storageFacets(c, &chschema.DesiredColumn{Codec: "ZSTD(9)", TTL: "toDateTime(u) + INTERVAL 1 DAY"})},
		schemamodel.Field{Name: "raw", StructName: "Event", Type: "String", GeneratedKind: "EPHEMERAL"},
		schemamodel.Field{Name: "tag", StructName: "Event", Type: "String", GeneratedKind: "EPHEMERAL", GeneratedExpression: "'new'"},
	)
	diff, err := schemadiff.CompareWithDialect(t.Context(), source, current, "clickhouse", runtime)
	c.Assert(err, qt.IsNil)
	statements, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, "clickhouse")
	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.DeepEquals, []string{
		"ALTER TABLE `events` ADD COLUMN `k` Int32 CODEC(Delta, ZSTD(3)), ADD COLUMN `note` Nullable(String) DEFAULT 'n' CODEC(ZSTD(9)) TTL toDateTime(u) + INTERVAL 1 DAY, " +
			"ADD COLUMN `raw` String EPHEMERAL defaultValueOfTypeName('String'), ADD COLUMN `tag` String EPHEMERAL 'new', MODIFY ORDER BY (a, u, k)",
	})
	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: source, CurrentSchema: current, Dialect: "clickhouse",
	})
	c.Assert(err, qt.IsNil)
	reverse, err := builtin.RenderSQL("clickhouse", plan.Reverse.Nodes...)
	c.Assert(err, qt.IsNil)
	key, dropK, dropNote := strings.Index(reverse, "MODIFY ORDER BY (a, u);"), strings.Index(reverse, "DROP COLUMN `k`;"), strings.Index(reverse, "DROP COLUMN `note`;")
	c.Assert(key >= 0 && key < dropK && key < dropNote, qt.IsTrue, qt.Commentf("%s", reverse))
}

// Dropping the last key expression while its column stays plans forward, and
// its reverse would add an existing column to the key, which ClickHouse
// refuses, so a migration with a down direction is refused.
func TestSortingKeyDropWithoutItsColumnHasNoReverse(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	source, current := sortingKeyFixture("a", schemamodel.Field{Name: "u", StructName: "Event", Type: "UInt64"})
	diff, err := schemadiff.CompareWithDialect(t.Context(), source, current, "clickhouse", runtime)
	c.Assert(err, qt.IsNil)
	statements, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, "clickhouse")
	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.DeepEquals, []string{"ALTER TABLE `events` MODIFY ORDER BY (a)"})
	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: source, CurrentSchema: current, Dialect: "clickhouse",
	})
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `.*column "u" is already in the table.*`)
	c.Assert(plan, qt.IsNil)
}
