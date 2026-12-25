package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
)

// engineOf returns the ENGINE option of the one CREATE TABLE of statements.
func engineOf(c *qt.C, statements *ast.StatementList) string {
	c.Helper()
	return tableOf(c, statements).Options["ENGINE"]
}

// A ClickHouse engine is read with its arguments, as SHOW CREATE TABLE prints
// it, and an empty argument list is the engine's name alone, which is how the
// server prints it back.
func TestParse_EngineArguments_HappyPath(t *testing.T) {
	rows := []struct {
		name, dialect, engine, want string
	}{
		{name: "a column argument", dialect: "clickhouse", engine: "ReplacingMergeTree(ver)", want: "ReplacingMergeTree(ver)"},
		{name: "a sign column", dialect: "clickhouse", engine: "CollapsingMergeTree(sign)", want: "CollapsingMergeTree(sign)"},
		{
			name: "string arguments", dialect: "clickhouse",
			engine: "ReplicatedMergeTree('/clickhouse/tables/{shard}/t', '{replica}')",
			want:   "ReplicatedMergeTree('/clickhouse/tables/{shard}/t', '{replica}')",
		},
		{name: "a nested call", dialect: "clickhouse", engine: "SummingMergeTree((a, b))", want: "SummingMergeTree((a, b))"},
		{name: "an empty list", dialect: "clickhouse", engine: "MergeTree()", want: "MergeTree"},
		{name: "space before the list", dialect: "clickhouse", engine: "ReplacingMergeTree (ver)", want: "ReplacingMergeTree(ver)"},
		{name: "no list", dialect: "clickhouse", engine: "MergeTree", want: "MergeTree"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			sql := "CREATE TABLE t (id Int32, ver UInt32, sign Int8, a Int32, b Int32) ENGINE = " + row.engine + " ORDER BY id;"

			statements, err := parseAs(row.dialect, sql)

			c.Assert(err, qt.IsNil)
			c.Assert(engineOf(c, statements), qt.Equals, row.want)
		})
	}
}

// An engine whose grammar takes no engine arguments keeps reading the engine
// as one name, and so does a document of no dialect and a dialect no
// descriptor names, so the argument list after it is refused. An argument
// list that is never closed is refused too.
func TestParse_EngineArguments_FailurePath(t *testing.T) {
	rows := []struct {
		name, dialect, sql, wantErr string
	}{
		{
			name: "an argument list on MySQL", dialect: "mysql",
			sql:     "CREATE TABLE t (id int) ENGINE = InnoDB(x);",
			wantErr: `line 1, column 40: expected SQL keyword, got Operator`,
		},
		{
			name: "an argument list in a document of no dialect", dialect: "",
			sql:     "CREATE TABLE t (id int) ENGINE = InnoDB(x);",
			wantErr: `line 1, column 40: expected SQL keyword, got Operator`,
		},
		{
			name: "an argument list for a dialect no descriptor names", dialect: "tidb",
			sql:     "CREATE TABLE t (id int) ENGINE = InnoDB(x);",
			wantErr: `line 1, column 40: expected SQL keyword, got Operator`,
		},
		{
			name: "an unclosed list on ClickHouse", dialect: "clickhouse",
			sql:     "CREATE TABLE t (id Int32, ver UInt32) ENGINE = ReplacingMergeTree(ver",
			wantErr: `line 1, column 66: unterminated argument list of ENGINE ReplacingMergeTree`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseAs(row.dialect, row.sql)

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}
