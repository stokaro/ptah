package clickhouse_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
)

// storageColumn is a column n with value as its ClickHouse column storage.
func storageColumn(name string, value *chschema.DesiredColumn) *ast.ColumnNode {
	column := ast.NewColumn(name, "INTEGER").SetNotNull()
	column.Facets = must.Must(schemaext.NewFacets(value))
	return column
}

// A column's CODEC and TTL follow its default and its comment, in the order
// the server prints them: 24.10 refuses a COMMENT written after a TTL.
func TestCreateTable_ColumnStorage_HappyPath(t *testing.T) {
	c := qt.New(t)
	column := storageColumn("n", &chschema.DesiredColumn{Codec: "Delta, ZSTD", TTL: "d + INTERVAL 1 DAY"})
	column.SetDefault("1").SetComment("c")
	tbl := ast.NewCreateTable("t").
		AddColumn(ast.NewColumn("id", "BIGINT").SetPrimary()).
		AddColumn(ast.NewColumn("d", "DateTime").SetNotNull()).
		AddColumn(column)
	tbl.SetOption("ENGINE", "MergeTree")

	c.Assert(render(t, tbl), qt.Equals, "CREATE TABLE `t` (\n  `id` Int64,\n  `d` DateTime,\n"+
		"  `n` Int32 DEFAULT '1' COMMENT 'c' CODEC(Delta, ZSTD) TTL d + INTERVAL 1 DAY\n) ENGINE = MergeTree ORDER BY (`id`);\n\n")
}

// A TTL on a column a key reads is refused, as the server refuses it with
// code 44; a codec on the same column is written.
func TestCreateTable_ColumnStorage_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name, option, key string
	}{
		{name: "the sorting key", option: "ORDER_BY", key: "d"},
		{name: "the partition key", option: "PARTITION_BY", key: "toYYYYMM(d)"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			tbl := ast.NewCreateTable("t").
				AddColumn(ast.NewColumn("id", "BIGINT").SetPrimary()).
				AddColumn(storageColumn("d", &chschema.DesiredColumn{Codec: "LZ4", TTL: "d + INTERVAL 1 DAY"}))
			tbl.SetOption("ENGINE", "MergeTree")
			tbl.SetOption(test.option, test.key)

			err := renderErr(tbl)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*column d has a TTL and a key of its table reads it.*`)
		})
	}
}
