package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform"
	"ptah.run/core/sqlext"
	"ptah.run/dialect/clickhouse/chsource"
	"ptah.run/dialect/mysql/mysqlsource"
	"ptah.run/internal/parser"
	"ptah.run/internal/pgtablesource"
)

// unterminatedGroupOwners are the owners whose column and table syntax the rows
// below write.
func unterminatedGroupOwners() parser.Option {
	return parser.WithSQL(must.Must(sqlext.NewSet(
		append(pgtablesource.SQL(), chsource.SQL(), mysqlsource.SQL())...)))
}

// A group that misses its closing parenthesis is refused where it opens. Read
// on, it holds every statement behind it, so the tables they declare leave the
// schema and schema apply drops them (stokaro/ptah#7651).
func TestParseUnterminatedGroup_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name: "a type in ADD COLUMN", dialect: platform.SQLite,
			sql:     "ALTER TABLE t ADD COLUMN x varchar(20;\nCREATE TABLE u (id int);",
			wantErr: `line 1, column 35: expected column type: unterminated type parameter list`,
		},
		{
			name: "a type in ALTER COLUMN TYPE", dialect: platform.Postgres,
			sql:     "ALTER TABLE t ALTER COLUMN a TYPE varchar(20;",
			wantErr: `line 1, column 42: expected type after ALTER COLUMN a TYPE: unterminated type parameter list`,
		},
		{
			name: "an interval's precision", dialect: platform.Postgres,
			sql:     "ALTER TABLE t ADD x interval day to second(6;",
			wantErr: `line 1, column 43: expected column type: unterminated type parameter list`,
		},
		{
			name: "a cast's type", dialect: platform.Postgres,
			sql:     "ALTER TABLE t ADD x text DEFAULT 'a'::varchar(10;",
			wantErr: `line 1, column 46: expected default value: unterminated type parameter list`,
		},
		{
			name: "an added CHECK", dialect: platform.Postgres,
			sql:     "ALTER TABLE t ADD CONSTRAINT c CHECK (a > 0;\nCREATE TABLE u (id int);",
			wantErr: `line 1, column 38: unterminated CHECK expression`,
		},
		{
			name: "a CHECK on an added column", dialect: platform.MySQL,
			sql:     "ALTER TABLE t ADD COLUMN x int CHECK (x > 0;",
			wantErr: `line 1, column 38: expected check expression: unterminated CHECK expression`,
		},
		{
			name: "a CHECK a later parenthesis would close", dialect: platform.Postgres,
			sql: "ALTER TABLE t ADD CONSTRAINT c CHECK (a > 0;\nCREATE TABLE u (id int);\n" +
				"ALTER TABLE t ADD CONSTRAINT d CHECK (a < 9));",
			wantErr: `line 1, column 38: unterminated CHECK expression`,
		},
		{
			name: "GENERATED ALWAYS AS", dialect: platform.Postgres,
			sql:     "ALTER TABLE t ADD COLUMN x int GENERATED ALWAYS AS (a+1;",
			wantErr: `line 1, column 52: unterminated generation expression`,
		},
		{
			name: "the short generated spelling", dialect: platform.MySQL,
			sql:     "ALTER TABLE t ADD COLUMN x int AS (a+1;",
			wantErr: `line 1, column 35: unterminated generation expression`,
		},
		{
			name: "identity options", dialect: platform.Postgres,
			sql:     "ALTER TABLE t ADD x int GENERATED ALWAYS AS IDENTITY (START WITH 1;",
			wantErr: `line 1, column 54: unterminated identity option list`,
		},
		{
			name: "a parenthesized default", dialect: platform.Postgres,
			sql:     "ALTER TABLE t ADD x int DEFAULT (1;",
			wantErr: `line 1, column 33: expected default value: unterminated DEFAULT expression`,
		},
		{
			name: "a default's call a later parenthesis would close", dialect: platform.Postgres,
			sql:     "ALTER TABLE t ADD x int DEFAULT abs(1;\nCREATE TABLE u (id int));",
			wantErr: `line 1, column 36: expected default value: unterminated argument list in default`,
		},
		{
			name: "an operator default", dialect: platform.Postgres,
			sql:     "ALTER TABLE t ADD x int DEFAULT 1 + abs(2;",
			wantErr: `line 1, column 40: expected default value: unterminated DEFAULT expression`,
		},
		{
			name: "an array default", dialect: platform.Postgres,
			sql:     "ALTER TABLE t ADD x int[] DEFAULT ARRAY[1;",
			wantErr: `line 1, column 40: expected default value: unterminated array literal in default`,
		},
		{
			name: "a USING expression", dialect: platform.Postgres,
			sql:     "ALTER TABLE t ALTER COLUMN a TYPE int USING (a+1;",
			wantErr: `line 1, column 45: unterminated USING expression`,
		},
		{
			name: "an index column list", dialect: platform.Postgres,
			sql:     "CREATE INDEX i ON t (lower(a);",
			wantErr: `line 1, column 21: unterminated index column list`,
		},
		{
			name: "a partial index's WHERE", dialect: platform.Postgres,
			sql:     "CREATE INDEX i ON t (a) WHERE (a > 0;",
			wantErr: `line 1, column 31: unterminated WHERE condition`,
		},
		{
			name: "a function's return type", dialect: platform.Postgres,
			sql:     "CREATE FUNCTION f() RETURNS TABLE (x int;",
			wantErr: `line 1, column 35: unterminated return type`,
		},
		{
			name: "function parameters", dialect: platform.Postgres,
			sql:     "CREATE FUNCTION f(a int; SELECT 1;",
			wantErr: `line 1, column 18: unterminated function parameters`,
		},
		{
			name: "a ClickHouse table clause", dialect: platform.ClickHouse,
			sql:     "CREATE TABLE v (b Int32) ENGINE = MergeTree ORDER BY (b;\nCREATE TABLE u (id Int32);",
			wantErr: `line 1, column 54: unterminated ORDER BY expression`,
		},
		{
			name: "ClickHouse engine arguments", dialect: platform.ClickHouse,
			sql:     "CREATE TABLE v (b Int32) ENGINE = ReplacingMergeTree(b ORDER BY b;",
			wantErr: `line 1, column 53: unterminated argument list of ENGINE ReplacingMergeTree`,
		},
		{
			name: "a bare CHECK", dialect: platform.ClickHouse,
			sql:     "ALTER TABLE t ADD CONSTRAINT c CHECK a > (0;",
			wantErr: `line 1, column 42: unterminated CHECK condition`,
		},
		{
			name: "an owner's column option", dialect: platform.MySQL,
			sql:     "ALTER TABLE t ADD x timestamp ON UPDATE CURRENT_TIMESTAMP(3;\nCREATE TABLE u (id int);",
			wantErr: `line 1, column 58: unterminated group after ON UPDATE`,
		},
		{
			name: "an owner's column option at the end", dialect: platform.ClickHouse,
			sql:     "ALTER TABLE t ADD COLUMN x String TTL (d + 1",
			wantErr: `line 1, column 39: unterminated group after TTL`,
		},
		{
			name: "an owner's table option", dialect: platform.Postgres,
			sql:     "CREATE TABLE v (b int) PARTITION BY RANGE (b;",
			wantErr: `line 1, column 43: unterminated group after PARTITION BY`,
		},
		{
			name: "a batch ends the statement", dialect: platform.SQLServer,
			sql:     "ALTER TABLE t ADD x AS (a+1\nGO\nCREATE TABLE u (id int))\n",
			wantErr: `line 1, column 24: unterminated generation expression`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect(test.dialect), unterminatedGroupOwners()).Parse()

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// A semicolon inside a string, a comment or a bracketed name is not the end of
// a statement, and a group that holds one is read whole.
func TestParseUnterminatedGroup_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
	}{
		{name: "a string in a CHECK", dialect: platform.Postgres,
			sql: "CREATE TABLE t (a text CHECK (a <> ';'));\nCREATE TABLE u (id int);"},
		{name: "a comment in a CHECK", dialect: platform.Postgres,
			sql: "CREATE TABLE t (a int CHECK (a > 0 /* ; */ -- ;\n));\nCREATE TABLE u (id int);"},
		{name: "a string in a default", dialect: platform.MySQL,
			sql: "CREATE TABLE t (a text DEFAULT (concat(';', ';')));\nCREATE TABLE u (id int);"},
		{name: "a string among type parameters", dialect: platform.MySQL,
			sql: "CREATE TABLE t (a enum(';', 'b'));\nCREATE TABLE u (id int);"},
		{name: "a bracketed name", dialect: platform.SQLServer,
			sql: "CREATE TABLE t ([a;b] int, c AS ([a;b] + 1));\nCREATE TABLE u (id int);"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect(test.dialect), unterminatedGroupOwners()).Parse()

			c.Assert(err, qt.IsNil)
			c.Assert(statements.Statements, qt.HasLen, 2)
		})
	}
}
