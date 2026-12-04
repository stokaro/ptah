package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
)

// A column option an owner of the dialect reads, such as ClickHouse's CODEC
// and TTL, ends a default or a computed expression written with an operator
// and no parentheses, as a clause of the column does. Read into the
// expression, the option would leave the column without it.
func TestParse_OperatorDefaultBeforeColumnOption_HappyPath(t *testing.T) {
	rows := []struct {
		name        string
		column      string
		wantDefault string
	}{
		{name: "a CODEC", column: "x Int32 DEFAULT 1 + 1 CODEC(ZSTD(1))", wantDefault: "1 + 1"},
		{name: "a TTL", column: "x Int32 DEFAULT 1 + 1 TTL d + INTERVAL 1 DAY", wantDefault: "1 + 1"},
		{name: "a CODEC and a TTL", column: "x Int32 DEFAULT 1 + 1 CODEC(ZSTD(1)) TTL d + INTERVAL 1 DAY", wantDefault: "1 + 1"},
		{name: "a name spelled codec after an operator", column: "x Int32 DEFAULT 1 + codec", wantDefault: "1 + codec"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseDialect(c, platform.ClickHouse,
				"CREATE TABLE t (id UInt64, d DateTime, "+row.column+", z UInt8) ENGINE = MergeTree ORDER BY id;")

			c.Assert(err, qt.IsNil)
			table, ok := statements.Statements[0].(*ast.CreateTableNode)
			c.Assert(ok, qt.IsTrue, qt.Commentf("got %T", statements.Statements[0]))
			c.Assert(table.Columns, qt.HasLen, 4)
			c.Assert(table.Columns[2].Default, qt.IsNotNil)
			c.Assert(table.Columns[2].Default.Expression, qt.Equals, row.wantDefault)
			c.Assert(table.Columns[3].Name, qt.Equals, "z")
		})
	}
}

// A computed expression ends at an owner's column option as a default does.
func TestParse_ComputedExpressionBeforeColumnOption_HappyPath(t *testing.T) {
	c := qt.New(t)

	statements, err := parseDialect(c, platform.ClickHouse,
		"CREATE TABLE t (id UInt64, x Int32 MATERIALIZED id + 1 CODEC(ZSTD(1)), z UInt8) ENGINE = MergeTree ORDER BY id;")

	c.Assert(err, qt.IsNil)
	table, ok := statements.Statements[0].(*ast.CreateTableNode)
	c.Assert(ok, qt.IsTrue, qt.Commentf("got %T", statements.Statements[0]))
	c.Assert(table.Columns, qt.HasLen, 3)
	c.Assert(table.Columns[1].GeneratedKind, qt.Equals, "MATERIALIZED")
	c.Assert(table.Columns[1].GeneratedExpression, qt.Equals, "id + 1")
	c.Assert(table.Columns[2].Name, qt.Equals, "z")
}

// A column clause the grammar names among its unread clauses, such as
// ClickHouse's SETTINGS and STATISTICS, ends an operator default and is
// refused there, as it is after a default in parentheses. On MySQL and
// MariaDB, which take an operator default only in parentheses, the refusal
// writes the parenthesized default without the ON UPDATE option an owner
// reads after it.
func TestParse_OperatorDefaultBeforeColumnOption_FailurePath(t *testing.T) {
	rows := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name:    "a SETTINGS after a ClickHouse default",
			dialect: platform.ClickHouse,
			sql:     "CREATE TABLE t (id UInt64, x Int32 DEFAULT 1 + 1 SETTINGS (max_compress_block_size = 1048576)) ENGINE = MergeTree ORDER BY id;",
			wantErr: `line 1, column 50: unsupported column attribute: SETTINGS`,
		},
		{
			name:    "a STATISTICS after a ClickHouse default",
			dialect: platform.ClickHouse,
			sql:     "CREATE TABLE t (id UInt64, x Int32 DEFAULT 1 + 1 STATISTICS(tdigest)) ENGINE = MergeTree ORDER BY id;",
			wantErr: `line 1, column 50: unsupported column attribute: STATISTICS`,
		},
		{
			name:    "a SETTINGS after a ClickHouse default in parentheses",
			dialect: platform.ClickHouse,
			sql:     "CREATE TABLE t (id UInt64, x Int32 DEFAULT (1) SETTINGS (max_compress_block_size = 1048576)) ENGINE = MergeTree ORDER BY id;",
			wantErr: `line 1, column 48: unsupported column attribute: SETTINGS`,
		},
		{
			name:    "an ON UPDATE after a MySQL default",
			dialect: platform.MySQL,
			sql:     "CREATE TABLE t (id int, x datetime DEFAULT now() + 1 ON UPDATE CURRENT_TIMESTAMP);",
			wantErr: `line 1, column 50: expected default value: now\(\) \+ 1 is an operator expression outside parentheses: ` +
				`write DEFAULT \(now\(\) \+ 1\); MySQL 26.10 takes an expression default only in parentheses .*`,
		},
		{
			name:    "an ON UPDATE after a MariaDB default",
			dialect: platform.MariaDB,
			sql:     "CREATE TABLE t (id int, x datetime DEFAULT now() + 1 ON UPDATE CURRENT_TIMESTAMP);",
			wantErr: `line 1, column 50: expected default value: now\(\) \+ 1 is an operator expression outside parentheses: ` +
				`write DEFAULT \(now\(\) \+ 1\); MariaDB 12.3 takes an expression default only in parentheses .*`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseDialect(c, row.dialect, row.sql)

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}
