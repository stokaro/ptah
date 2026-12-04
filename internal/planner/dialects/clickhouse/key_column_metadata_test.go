package clickhouse_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// keyedCatalog is a table sorted by (id, d) whose column d has a default and
// a comment.
func keyedCatalog() *catalog.Database {
	storage := &chschema.ObservedTable{Engine: "MergeTree", OrderBy: "id, d", PrimaryKey: "id, d"}
	return &catalog.Database{FeatureCoverage: observedIndexCoverage(), Tables: []catalog.Table{{
		Name: "events", Facets: must.Must(schemaext.NewFacets(storage)),
		Columns: []catalog.Column{
			{Name: "id", DataType: "UInt64", ColumnType: "UInt64", IsNullable: "NO", IsPrimaryKey: true},
			{Name: "d", DataType: "Date", ColumnType: "Date", IsNullable: "NO", IsPrimaryKey: true, ColumnDefault: new("toDate('2000-01-01')"), Comment: "day"},
		},
	}}}
}

// keyedSource declares the table of [keyedCatalog] with column d as given.
func keyedSource(d schemamodel.Field) *schemamodel.Database {
	d.Name, d.StructName = "d", "Event"
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "events", StructName: "Event", Overrides: map[string]map[string]string{"clickhouse": {"order_by": "id, d"}}}},
		Fields: []schemamodel.Field{{Name: "id", StructName: "Event", Type: "UInt64"}, d},
	}
}

// ClickHouse changes the comment or the default of a sorting-key column in
// place: measured on 26.3, `MODIFY COLUMN d DEFAULT ...` and
// `COMMENT COLUMN d '...'` run on such a column. The plan writes them, the
// default without the type, which a nullable column the key reads would lose
// its Nullable in.
func TestKeyColumnMetadataChangeIsPlannedInPlace(t *testing.T) {
	for _, test := range []struct {
		name string
		d    schemamodel.Field
		want []string
	}{
		{
			name: "comment", d: schemamodel.Field{Type: "Date", DefaultExpr: "toDate('2000-01-01')", Comment: "the day"},
			want: []string{"ALTER TABLE `events` COMMENT COLUMN `d` 'the day'"},
		},
		{
			name: "default", d: schemamodel.Field{Type: "Date", DefaultExpr: "toDate('2001-01-01')", Comment: "day"},
			want: []string{"ALTER TABLE `events` MODIFY COLUMN `d` DEFAULT toDate('2001-01-01')"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			diff, err := schemadiff.CompareWithDialect(t.Context(), keyedSource(test.d), keyedCatalog(), "clickhouse", runtime)
			c.Assert(err, qt.IsNil)

			statements, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, "clickhouse")

			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, test.want)
		})
	}
}

// A type change of the same column stays refused, as ClickHouse refuses it:
// measured on 26.3, `MODIFY COLUMN d Date32` answers `ALTER of key column d is
// forbidden`.
func TestKeyColumnTypeChangeIsRefused(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	d := schemamodel.Field{Type: "Date32", DefaultExpr: "toDate('2000-01-01')", Comment: "day"}
	diff, err := schemadiff.CompareWithDialect(t.Context(), keyedSource(d), keyedCatalog(), "clickhouse", runtime)
	c.Assert(err, qt.IsNil)

	statements, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, "clickhouse")

	c.Assert(err, qt.ErrorMatches, `(?s).*column "d" is used by ClickHouse storage; its removal or modification requires a storage rewrite.*`)
	c.Assert(statements, qt.IsNil)
}
