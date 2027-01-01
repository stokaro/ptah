package clickhouse_test

import (
	"cmp"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// columnStorageFixture is a live `events` table sorted by id and partitioned
// by d, with the columns id, d and n, and a declaration of the same table.
// declared and held are the CODEC and TTL of n on each side.
type columnStorageFixture struct {
	declared, held chschema.ColumnStorage
	// claims makes the source claim every column's clauses, as a SQL
	// document does.
	claims bool
	// keyTTL gives the sorting key column id a declared TTL.
	keyTTL string
	// declaredType is the type the declaration gives n, Int32 when empty; the
	// server holds Int32.
	declaredType string
	// declaredDefault is the default expression the declaration gives n; the
	// server holds none.
	declaredDefault string
}

func (f columnStorageFixture) plan(c *qt.C) ([]string, error) {
	c.Helper()
	runtime := builtintest.Runtime()
	storage := &chschema.ObservedTable{Engine: "MergeTree", OrderBy: "id", PrimaryKey: "id", PartitionBy: "toYYYYMM(d)", Settings: "index_granularity = 8192"}
	fields := []schemamodel.Field{
		{Name: "id", StructName: "Event", Type: "UInt64"},
		{Name: "d", StructName: "Event", Type: "DateTime"},
		{Name: "n", StructName: "Event", Type: cmp.Or(f.declaredType, "Int32"), DefaultExpr: f.declaredDefault, Facets: storageFacets(c, &chschema.DesiredColumn{Codec: f.declared.Codec, TTL: f.declared.TTL})},
	}
	fields[0].Facets = storageFacets(c, &chschema.DesiredColumn{TTL: f.keyTTL})
	source := &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "events", StructName: "Event", Facets: must.Must(schemaext.NewFacets(storage.Desired()))}},
		Fields: fields,
	}
	if f.claims {
		source.FeatureCoverage = must.Must(chschema.ColumnCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))
	}
	held := must.Must(chschema.WithObservedColumn(schemaext.Facets{}, f.held))
	current := &catalog.Database{FeatureCoverage: observedStorageCoverage(), Tables: []catalog.Table{{
		Name: "events", Facets: must.Must(schemaext.NewFacets(storage)), Columns: []catalog.Column{
			{Name: "id", DataType: "UInt64", ColumnType: "UInt64", IsNullable: "NO", IsPrimaryKey: true},
			{Name: "d", DataType: "DateTime", ColumnType: "DateTime", IsNullable: "NO"},
			{Name: "n", DataType: "Int32", ColumnType: "Int32", IsNullable: "NO", Facets: held},
		},
	}}}
	diff, err := schemadiff.CompareWithDialect(c.Context(), source, current, "clickhouse", runtime)
	if err != nil {
		return nil, err
	}
	return planner.GenerateSchemaDiffSQLStatementsWithOptions(c.Context(), runtime, diff, "clickhouse", allowRebuild())
}

// storageFacets holds value, or nothing when value states no clause.
func storageFacets(c *qt.C, value *chschema.DesiredColumn) schemaext.Facets {
	c.Helper()
	if *value == (chschema.DesiredColumn{}) {
		return schemaext.Facets{}
	}
	return must.Must(schemaext.NewFacets(value))
}

// A codec or a TTL that changes is set or removed in place, one MODIFY COLUMN
// per clause; a TTL names the type the server holds, which 24.10 requires.
// What the server prints for a declared clause plans nothing.
func TestColumnStorage_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name string
		f    columnStorageFixture
		want []string
	}{
		{
			name: "a codec is set",
			f:    columnStorageFixture{claims: true, declared: chschema.ColumnStorage{Codec: "ZSTD(3)"}},
			want: []string{"ALTER TABLE `events` MODIFY COLUMN `n` CODEC(ZSTD(3))"},
		},
		{
			name: "a codec is changed",
			f:    columnStorageFixture{claims: true, declared: chschema.ColumnStorage{Codec: "LZ4"}, held: chschema.ColumnStorage{Codec: "ZSTD(1)"}},
			want: []string{"ALTER TABLE `events` MODIFY COLUMN `n` CODEC(LZ4)"},
		},
		{
			name: "a codec the declaration leaves out is removed",
			f:    columnStorageFixture{claims: true, held: chschema.ColumnStorage{Codec: "ZSTD(1)"}},
			want: []string{"ALTER TABLE `events` MODIFY COLUMN `n` REMOVE CODEC"},
		},
		{
			name: "a TTL is set with the held type",
			f:    columnStorageFixture{claims: true, declared: chschema.ColumnStorage{TTL: "d + INTERVAL 1 DAY"}},
			want: []string{"ALTER TABLE `events` MODIFY COLUMN `n` Int32 TTL d + INTERVAL 1 DAY"},
		},
		{
			// MODIFY COLUMN keeps the TTL, and the TTL statement names the
			// held type, so it has to run before the type changes.
			name: "a TTL is set before the column's type changes",
			f:    columnStorageFixture{claims: true, declaredType: "Int64", declared: chschema.ColumnStorage{TTL: "d + INTERVAL 1 DAY"}},
			want: []string{"ALTER TABLE `events` MODIFY COLUMN `n` Int32 TTL d + INTERVAL 1 DAY", "ALTER TABLE `events` MODIFY COLUMN `n` Int64"},
		},
		{
			// A codec chosen for the declared type may not fit the held one,
			// and the held codec may not fit the declared type.
			name: "a codec set while the type changes is set after it, and the held one removed before",
			f:    columnStorageFixture{claims: true, declaredType: "Int64", declared: chschema.ColumnStorage{Codec: "T64"}, held: chschema.ColumnStorage{Codec: "ZSTD(1)"}},
			want: []string{
				"ALTER TABLE `events` MODIFY COLUMN `n` REMOVE CODEC",
				"ALTER TABLE `events` MODIFY COLUMN `n` Int64",
				"ALTER TABLE `events` MODIFY COLUMN `n` CODEC(T64)",
			},
		},
		{
			name: "a codec set while only the default changes is set in one statement",
			f:    columnStorageFixture{claims: true, declaredDefault: "5", declared: chschema.ColumnStorage{Codec: "T64"}, held: chschema.ColumnStorage{Codec: "ZSTD(1)"}},
			want: []string{"ALTER TABLE `events` MODIFY COLUMN `n` CODEC(T64)", "ALTER TABLE `events` MODIFY COLUMN `n` DEFAULT 5"},
		},
		{
			name: "a TTL the declaration leaves out is removed",
			f:    columnStorageFixture{claims: true, held: chschema.ColumnStorage{TTL: "d + toIntervalDay(1)"}},
			want: []string{"ALTER TABLE `events` MODIFY COLUMN `n` REMOVE TTL"},
		},
		{
			name: "both clauses change, the codec first",
			f: columnStorageFixture{claims: true, declared: chschema.ColumnStorage{Codec: "LZ4", TTL: "d + INTERVAL 2 DAY"},
				held: chschema.ColumnStorage{Codec: "ZSTD(1)", TTL: "d + toIntervalDay(1)"}},
			want: []string{"ALTER TABLE `events` MODIFY COLUMN `n` CODEC(LZ4)", "ALTER TABLE `events` MODIFY COLUMN `n` Int32 TTL d + INTERVAL 2 DAY"},
		},
		{
			name: "the server's spelling of the declared clauses",
			f: columnStorageFixture{claims: true, declared: chschema.ColumnStorage{Codec: "Delta, ZSTD", TTL: "d + INTERVAL 1 DAY"},
				held: chschema.ColumnStorage{Codec: "Delta(4), ZSTD(1)", TTL: "d + toIntervalDay(1)"}},
			want: make([]string, 0),
		},
		{
			name: "a source without the claim keeps what the server holds",
			f:    columnStorageFixture{held: chschema.ColumnStorage{Codec: "ZSTD(1)", TTL: "d + toIntervalDay(1)"}},
			want: make([]string, 0),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := test.f.plan(c)

			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, test.want)
		})
	}
}

// A TTL on a key column is refused before any statement: the server refuses
// it with code 44, after the statements ahead of it ran.
func TestColumnStorage_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name, keyTTL string
	}{
		{name: "the sorting key column", keyTTL: "toDateTime(id) + INTERVAL 1 DAY"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := columnStorageFixture{claims: true, keyTTL: test.keyTTL}.plan(c)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*column id has a TTL and a key of its table reads it; ClickHouse refuses a TTL on a sorting, primary or partition key column.*`)
			c.Assert(statements, qt.IsNil)
		})
	}
}
