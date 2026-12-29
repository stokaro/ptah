package chsource_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/yamlschema"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/parser"
	"ptah.run/internal/sqlschema"
)

// A column's CODEC and TTL are read into its ClickHouse column value, as
// written, in either order and beside the clauses the parser reads itself.
func TestSQLColumnStorage_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name, column string
		want         chschema.ColumnStorage
	}{
		{name: "a codec with comments", column: "n Int64 CODEC(Delta, -- time\n ZSTD -- level\n)", want: chschema.ColumnStorage{Codec: "Delta, \n ZSTD"}},
		{name: "a TTL followed by a comment", column: "n Int32 TTL d + INTERVAL 1 DAY -- expires\n", want: chschema.ColumnStorage{TTL: "d + INTERVAL 1 DAY"}},
		{name: "a codec", column: "n Int32 CODEC(ZSTD(1))", want: chschema.ColumnStorage{Codec: "ZSTD(1)"}},
		{name: "a codec chain", column: "n Int64 CODEC(Delta, ZSTD)", want: chschema.ColumnStorage{Codec: "Delta, ZSTD"}},
		{name: "a TTL", column: "n Int32 TTL d + INTERVAL 1 DAY", want: chschema.ColumnStorage{TTL: "d + INTERVAL 1 DAY"}},
		{name: "both, after a default and a comment", column: "n Int32 DEFAULT 1 COMMENT 'c' CODEC(LZ4) TTL d + INTERVAL 1 DAY",
			want: chschema.ColumnStorage{Codec: "LZ4", TTL: "d + INTERVAL 1 DAY"}},
		{name: "the TTL first", column: "n Int32 TTL d + INTERVAL 1 DAY CODEC(LZ4)", want: chschema.ColumnStorage{Codec: "LZ4", TTL: "d + INTERVAL 1 DAY"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sql := "CREATE TABLE t (id UInt64, d DateTime, " + test.column + ") ENGINE = MergeTree ORDER BY id;"

			statements, err := parser.NewParser(sql, parser.WithDialect("clickhouse"), parser.WithSQL(builtintest.Runtime().SQL())).Parse()

			c.Assert(err, qt.IsNil)
			table, ok := statements.Statements[0].(*ast.CreateTableNode)
			c.Assert(ok, qt.IsTrue)
			got, err := chschema.Column(table.Columns[2].Facets)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
			c.Assert(table.Columns[2].Facets.TargetScope(chschema.ColumnKind), qt.DeepEquals, []string{"clickhouse"})
			plain, err := chschema.Column(table.Columns[1].Facets)
			c.Assert(err, qt.IsNil)
			c.Assert(plain, qt.Equals, chschema.ColumnStorage{})
		})
	}
}

// A SQL document states every column's clauses, so a column it writes without
// one declares the clause absent and a plan removes the one the server holds. A
// YAML document has no spelling for either clause and makes no such claim, so a
// plan keeps what the server holds.
func TestSQLColumnStorageCoverage_HappyPath(t *testing.T) {
	c := qt.New(t)
	column := objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).ColumnParts("", "t", "n")

	sqlDB, _, err := sqlschema.ReadWith(c.Context(), []byte("CREATE TABLE t (id UInt64, n Int32) ENGINE = MergeTree ORDER BY id;"), "clickhouse", nil,
		sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	c.Assert(err, qt.IsNil)
	yamlDB, err := yamlschema.Parse(c.Context(), builtintest.Runtime().YAML(), []byte("tables:\n  t:\n    columns:\n      id: {type: UInt64}\n      n: {type: Int32}\n"))
	c.Assert(err, qt.IsNil)

	c.Assert(sqlDB.Fields[1].Facets.IsZero(), qt.IsTrue)
	c.Assert(sqlDB.FeatureCoverage.Lookup(chschema.ColumnKind, column).State, qt.Equals, schemaext.Complete)
	c.Assert(yamlDB.FeatureCoverage.Lookup(chschema.ColumnKind, column).State, qt.Not(qt.Equals), schemaext.Complete)
}

// A clause the owner cannot read whole is refused, naming the column, rather
// than kept in part.
func TestSQLColumnStorage_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, column, wantErr string }{
		{name: "a codec twice", column: "n Int32 CODEC(LZ4) CODEC(ZSTD)", wantErr: `(?s).*column n: CODEC is written twice.*`},
		{name: "a TTL twice", column: "n Int32 TTL d TTL d", wantErr: `(?s).*column n: TTL is written twice.*`},
		{name: "no list after CODEC", column: "n Int32 CODEC ZSTD", wantErr: `(?s).*column n: expected \( after CODEC.*`},
		{name: "an empty list", column: "n Int32 CODEC()", wantErr: `(?s).*column n: CODEC names no codec.*`},
		{name: "text after the list", column: "n Int32 CODEC(LZ4) x", wantErr: `(?s).*column n: unexpected "x" after CODEC\(LZ4\).*`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sql := "CREATE TABLE t (id UInt64, d DateTime, " + test.column + ") ENGINE = MergeTree ORDER BY id;"

			statements, err := parser.NewParser(sql, parser.WithDialect("clickhouse"), parser.WithSQL(builtintest.Runtime().SQL())).Parse()

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}
