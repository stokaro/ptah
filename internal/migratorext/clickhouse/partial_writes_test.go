package clickhouse_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"

	"ptah.run/core/dataext"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/clickhouse"
)

// tableAnswer is what the server says of the table an INSERT names. It answers
// no row when engine is empty.
type tableAnswer struct {
	engine    string
	views     int64
	blockRows int64
	err       error
}

func (a tableAnswer) Err() error { return a.err }

func (a tableAnswer) Scan(targets ...any) error {
	if a.err != nil {
		return a.err
	}
	if a.engine == "" {
		return sql.ErrNoRows
	}
	*targets[0].(*string) = a.engine
	*targets[1].(*int64) = a.views
	*targets[2].(*int64) = a.blockRows
	return nil
}

// session answers every query with one table and keeps what the query bound.
type session struct {
	migratorext.Queryer
	answer tableAnswer
	bound  []any
}

func (s *session) QueryRowContext(_ context.Context, _ string, args ...any) dataext.Row {
	s.bound = args
	return s.answer
}

func significant(statement string) []lexer.Token {
	lexr := lexer.NewLexerWithOptions(statement, dialectlexer.Options("clickhouse"))
	var tokens []lexer.Token
	for token := lexr.NextToken(); token.Type != lexer.TokenEOF; token = lexr.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	return tokens
}

func TestPartialWrites_MayHaveKeptRows(t *testing.T) {
	plain := tableAnswer{engine: "MergeTree", blockRows: 1048449}
	watched := tableAnswer{engine: "MergeTree", views: 1, blockRows: 1048449}
	tests := []struct {
		name      string
		statement string
		table     tableAnswer
		failure   error
		want      bool
	}{
		{name: "a schema statement", statement: "CREATE TABLE t (a Int32) ENGINE = Memory", failure: &clickhousedriver.Exception{Code: 57}, want: false},
		{name: "a missing table", statement: "INSERT INTO t SELECT 1", failure: &clickhousedriver.Exception{Code: 60}, want: false},
		{name: "a missing database", statement: "INSERT INTO d.t SELECT 1", failure: &clickhousedriver.Exception{Code: 81}, want: false},
		{name: "a table the catalog does not show", statement: "INSERT INTO t SELECT 1", failure: &clickhousedriver.Exception{Code: 469}, want: true},
		{name: "a missing table of a view", statement: "INSERT INTO t SELECT 1", table: watched, failure: &clickhousedriver.Exception{Code: 60}, want: true},
		{name: "a missing column of the query", statement: "INSERT INTO t SELECT b FROM s", table: plain, failure: &clickhousedriver.Exception{Code: 47}, want: false},
		{name: "a missing column after WITH", statement: "WITH 1 AS x INSERT INTO t SELECT b FROM s", table: plain, failure: &clickhousedriver.Exception{Code: 47}, want: false},
		{name: "a missing column on another server", statement: "INSERT INTO t SELECT b FROM s", table: plain, failure: &clickhousedriver.Exception{Code: 47, Message: "Received from other:9000. DB::Exception: Unknown identifier"}, want: true},
		{name: "a missing column behind a distributed table", statement: "INSERT INTO t SELECT 1", table: tableAnswer{engine: "Distributed", blockRows: 1048449}, failure: &clickhousedriver.Exception{Code: 47}, want: true},
		{name: "a syntax error", statement: "INSERT INTO t SELECT FROM", table: watched, failure: &clickhousedriver.Exception{Code: 62}, want: false},
		{name: "a constraint in a query", statement: "INSERT INTO t SELECT a FROM s", table: plain, failure: &clickhousedriver.Exception{Code: 469}, want: true},
		{name: "a constraint in a list", statement: "INSERT INTO t (a) VALUES (1), (2)", table: plain, failure: &clickhousedriver.Exception{Code: 469}, want: false},
		{name: "a constraint in a list with a subquery", statement: "INSERT INTO t (a) VALUES (1), ((SELECT 2))", table: plain, failure: &clickhousedriver.Exception{Code: 469}, want: false},
		{name: "a constraint in a list of two blocks", statement: "INSERT INTO t (a) VALUES (1), (2)", table: tableAnswer{engine: "MergeTree", blockRows: 1}, failure: &clickhousedriver.Exception{Code: 469}, want: true},
		{name: "a constraint in a list with settings", statement: "INSERT INTO t (a) SETTINGS max_insert_block_size = 1 VALUES (1), (2)", table: plain, failure: &clickhousedriver.Exception{Code: 469}, want: true},
		{name: "a syntax error in a list of two blocks", statement: "INSERT INTO t (a) VALUES (1), (2", table: tableAnswer{engine: "MergeTree", blockRows: 1}, failure: &clickhousedriver.Exception{Code: 62}, want: true},
		{name: "a full disk", statement: "INSERT INTO t (a) VALUES (1), (2)", table: plain, failure: &clickhousedriver.Exception{Code: 243}, want: true},
		{name: "a table function", statement: "INSERT INTO FUNCTION file('x.csv') SELECT 1", table: plain, failure: &clickhousedriver.Exception{Code: 60}, want: true},
		{name: "a catalog that does not answer", statement: "INSERT INTO t SELECT b FROM s", table: tableAnswer{err: errors.New("gone")}, failure: &clickhousedriver.Exception{Code: 47}, want: true},
		{name: "a failure no server answered", statement: "INSERT INTO t SELECT 1", table: plain, failure: errors.New("refused by the client"), want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			q := &session{answer: test.table}

			got := clickhouse.Services().PartialWrites.MayHaveKeptRows(
				c.Context(), q, significant(test.statement), len(test.statement), test.failure)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// The catalog is asked about the table under the names it stores, without
// their quotes.
func TestPartialWrites_MayHaveKeptRows_NamesTheTable(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		want      []any
	}{
		{name: "a bare name", statement: "INSERT INTO t SELECT 1", want: []any{"t", "", ""}},
		{name: "a qualified name", statement: "INSERT INTO TABLE d.t (a) SELECT 1", want: []any{"t", "d", "d"}},
		{name: "quoted names", statement: "INSERT INTO `my db`.\"my table\" SELECT 1", want: []any{"my table", "my db", "my db"}},
		{name: "a name with an escape", statement: "INSERT INTO `a\\`b` SELECT 1", want: nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			q := &session{answer: tableAnswer{engine: "MergeTree"}}

			clickhouse.Services().PartialWrites.MayHaveKeptRows(
				c.Context(), q, significant(test.statement), len(test.statement), &clickhousedriver.Exception{Code: 60})

			c.Assert(q.bound, qt.DeepEquals, test.want)
		})
	}
}

// An error of the analysis came before the first row. The same code from a
// function that computed a value does not say so, and its text tells them apart.
func TestPartialWrites_MayHaveKeptRows_QueryErrors(t *testing.T) {
	const (
		converting = "Cannot parse string 'x' as Int64: while converting source column `'x'` to destination column v"
		scope      = "Illegal types String and UInt8 of arguments of function plus: In scope SELECT plus('a', 1)"
		running    = ": while executing 'FUNCTION _CAST(s :: 0, Int64 :: 1) -> _CAST(s, Int64) Int64 : 2'"
	)
	tests := []struct {
		name    string
		code    int32
		message string
		want    bool
	}{
		{name: "an unknown type", code: 50},
		{name: "an aggregate in an aggregate", code: 184},
		{name: "a wrong argument", code: 36, message: "Function dateDiff does not support 'x' unit: In scope SELECT 1"},
		{name: "a wrong argument of a row", code: 36, message: "bad" + running, want: true},
		{name: "a missing file", code: 107, message: "File /x.csv doesn't exist"},
		{name: "a file that is missing later", code: 107, message: "File /x.csv doesn't exist: While executing File", want: true},
		{name: "a function that is not implemented", code: 48, message: "not implemented"},
		{name: "a subquery of two rows", code: 125, message: "Scalar subquery returned more than one row"},
		{name: "a UNION ALL of other columns", code: 258, message: "Different number of columns in UNION ALL elements"},
		{name: "an alias that is used twice", code: 179, message: "Multiple expressions a for alias a"},
		{name: "a table without FINAL", code: 181, message: "Storage Memory doesn't support FINAL"},
		{name: "a table without SAMPLE", code: 141, message: "Storage MergeTree doesn't support sampling"},
		{name: "an ASOF JOIN without its condition", code: 403, message: "Missing ASOF inequality"},
		{name: "a missing table that a row asks for", code: 60, message: "Unknown table src" + running, want: true},
		{name: "a missing column that a row asks for", code: 47, message: "Unknown identifier v" + running, want: true},
		{name: "a UNION ALL that a row asks for", code: 258, message: "Different number of columns" + running, want: true},
		{name: "a constant that does not convert", code: 6, message: converting},
		{name: "a row that does not convert", code: 6, message: converting + running, want: true},
		{name: "a text that says neither", code: 6, message: "Cannot parse string 'x' as Int64", want: true},
		{name: "an argument of another type", code: 43, message: scope},
		{name: "an unknown element of an enum", code: 691, message: "Unknown element 'zz' for enum: while converting source column `'zz'`"},
		{name: "a broken constraint", code: 469, message: "Constraint `small` is violated at row 4: in scope of nothing", want: true},
		{name: "another server", code: 50, message: "Received from other:9000. DB::Exception: Unknown data type", want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			const statement = "INSERT INTO t SELECT a FROM s"
			q := &session{answer: tableAnswer{engine: "MergeTree", blockRows: 1048449}}

			got := clickhouse.Services().PartialWrites.MayHaveKeptRows(c.Context(), q, significant(statement),
				len(statement), &clickhousedriver.Exception{Code: test.code, Message: test.message})

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// The text alone says which statements can keep a part, whatever the failure.
func TestPartialWrites_KeepsPart(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		want      bool
	}{
		{name: "an INSERT", statement: "INSERT INTO t VALUES (1)", want: true},
		{name: "an INSERT after WITH", statement: "WITH 1 AS x INSERT INTO t SELECT x", want: true},
		{name: "an INSERT as another user", statement: "EXECUTE AS app INSERT INTO t SELECT 1", want: true},
		{name: "two partitions", statement: "ALTER TABLE t ATTACH PARTITION 1 FROM a, ATTACH PARTITION 2 FROM b", want: true},
		{name: "a filled table", statement: "CREATE TABLE t ENGINE = Memory AS SELECT 1", want: true},
		{name: "a populated view", statement: "CREATE MATERIALIZED VIEW t ENGINE = Memory POPULATE AS SELECT 1", want: true},
		{name: "a restore into tables with rows", statement: "RESTORE TABLE t FROM Disk('b', 'x') SETTINGS allow_non_empty_tables = 1", want: true},
		{name: "a restore", statement: "RESTORE TABLE t FROM Disk('b', 'x')"},
		{name: "a table", statement: "CREATE TABLE t (a Int32) ENGINE = Memory"},
		{name: "a column", statement: "ALTER TABLE t ADD COLUMN b Int32"},
		{name: "another user of the session", statement: "EXECUTE AS app"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(clickhouse.Services().PartialWrites.KeepsPart(significant(test.statement)), qt.Equals, test.want)
		})
	}
}

// Statements other than an INSERT add or change rows too.
func TestPartialWrites_MayHaveKeptRows_OtherStatements(t *testing.T) {
	there := tableAnswer{engine: "MergeTree", blockRows: 1048449}
	const missing = 60
	tests := []struct {
		name      string
		statement string
		table     tableAnswer
		code      int32
		want      bool
	}{
		{name: "two partitions", statement: "ALTER TABLE t ATTACH PARTITION 1 FROM a, ATTACH PARTITION 2 FROM b", table: there, code: missing, want: true},
		{name: "two partitions on a cluster", statement: "ALTER TABLE d.t ON CLUSTER c (ATTACH PARTITION 1 FROM a), (ATTACH PARTITION 2 FROM b)", table: there, code: missing, want: true},
		{name: "two partitions of a missing table", statement: "ALTER TABLE t ATTACH PARTITION 1 FROM a, ATTACH PARTITION 2 FROM b", code: missing},
		{name: "two partitions with a syntax error", statement: "ALTER TABLE t ATTACH PARTITION 1 FROM a, ATTACH PARTITION FROM b", table: there, code: 62},
		{name: "a partition and a column", statement: "ALTER TABLE t ATTACH PARTITION 1 FROM a, ADD COLUMN b Int32", table: there, code: 15, want: true},
		{name: "one partition", statement: "ALTER TABLE t ATTACH PARTITION 1 FROM a", table: there, code: missing},
		{name: "every partition", statement: "ALTER TABLE t ATTACH PARTITION ALL FROM a", table: there, code: 243, want: true},
		{name: "every partition of a missing table", statement: "ALTER TABLE t ATTACH PARTITION ALL FROM a", table: there, code: missing},
		{name: "every partition of another structure", statement: "ALTER TABLE t ATTACH PARTITION ALL FROM a", table: there, code: 122},
		{name: "a detached partition", statement: "ALTER TABLE t ATTACH PARTITION 1, ATTACH PARTITION 2", table: there, code: 233},
		{name: "an update and a column", statement: "ALTER TABLE t UPDATE a = a + 1 WHERE 1, ADD COLUMN b Int32", table: there, code: 15, want: true},
		{name: "a second command without a privilege", statement: "ALTER TABLE t ATTACH PARTITION 1 FROM a, ATTACH PARTITION 2 FROM b", table: there, code: 497},
		{name: "an update of two columns", statement: "ALTER TABLE t UPDATE a = a + 1, b = 2 WHERE 1", table: there, code: 47},
		{name: "an update of a key column", statement: "ALTER TABLE t UPDATE a = 1 WHERE 1", table: there, code: 420},
		{name: "an update to a value that does not convert", statement: "ALTER TABLE t UPDATE a = 'x' WHERE 1", table: there, code: 6},
		{name: "an update of two columns and a column", statement: "ALTER TABLE t UPDATE a = a + 1, b = 2 WHERE 1, DROP COLUMN c", table: there, code: 10, want: true},
		{name: "two columns", statement: "ALTER TABLE t ADD COLUMN a Decimal(9, 2), ADD COLUMN b Int32", table: there, code: 15},
		{name: "another user", statement: "EXECUTE AS app INSERT INTO t SELECT a FROM s", table: there, code: 395, want: true},
		{name: "another user and a missing column", statement: "EXECUTE AS app INSERT INTO t SELECT b FROM s", table: there, code: 47},
		{name: "another user of the session", statement: "EXECUTE AS app", table: there, code: 497},
		{name: "a filled table that is there", statement: "CREATE TABLE IF NOT EXISTS t ENGINE = MergeTree ORDER BY tuple() AS SELECT a FROM s", table: there, code: 395, want: true},
		{name: "a filled table that is gone", statement: "CREATE TABLE t ENGINE = MergeTree ORDER BY tuple() AS SELECT a FROM s", code: 395},
		{name: "a filled table that was there before", statement: "CREATE TABLE t ENGINE = MergeTree ORDER BY tuple() AS SELECT a FROM s", table: there, code: 57},
		{name: "a filled table and a missing column", statement: "CREATE TABLE IF NOT EXISTS t ENGINE = Memory AS (SELECT b FROM s)", code: 47},
		{name: "a filled table with one column too many", statement: "CREATE TABLE IF NOT EXISTS t (a Int32) ENGINE = Memory AS SELECT 1, 2", table: there, code: 20, want: true},
		{name: "a filled table that INSERT is denied on", statement: "CREATE TABLE t (a Int32) ENGINE = Memory AS SELECT 1", table: there, code: 497, want: true},
		{name: "a filled table with a syntax error", statement: "CREATE TABLE t (a Int32) ENGINE = Memory AS SELECT 1 FROM", table: there, code: 62},
		{name: "a filled table in parentheses", statement: "CREATE TABLE IF NOT EXISTS t ENGINE = Memory AS (SELECT b FROM s)", table: there, code: 395, want: true},
		{name: "a table that is replaced", statement: "CREATE OR REPLACE TABLE t ENGINE = Memory AS SELECT a FROM s", table: there, code: 395},
		{name: "a table without rows", statement: "CREATE TABLE t AS s", table: there, code: 159},
		{name: "a clone", statement: "CREATE TABLE t CLONE AS s", table: there, code: 243, want: true},
		{name: "a populated view", statement: "CREATE MATERIALIZED VIEW IF NOT EXISTS t ENGINE = Memory POPULATE AS SELECT a FROM s", table: there, code: 395, want: true},
		{name: "a view that starts empty", statement: "CREATE MATERIALIZED VIEW t ENGINE = Memory AS SELECT a FROM s", table: there, code: 395},
		{name: "a restore into a table with rows", statement: "RESTORE TABLE t FROM Disk('b', 'x') SETTINGS allow_non_empty_tables = 1", table: there, code: 243, want: true},
		{name: "a restore", statement: "RESTORE TABLE t FROM Disk('b', 'x')", table: there, code: 243},
		{name: "rows after a format", statement: `INSERT INTO t FORMAT JSONEachRow {"v": "x"}`, table: there, code: 27},
		{name: "a full disk after a format", statement: `INSERT INTO t FORMAT JSONEachRow {"v": 1}`, table: there, code: 243, want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			q := &session{answer: test.table}

			got := clickhouse.Services().PartialWrites.MayHaveKeptRows(c.Context(), q, significant(test.statement),
				len(test.statement), &clickhousedriver.Exception{Code: test.code})

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// A statement that reads leaves nothing in the session, and EXECUTE AS leaves
// its user only where nothing follows it.
func TestSessionEffect(t *testing.T) {
	tests := []struct {
		statement string
		want      migratorext.SessionEffect
	}{
		{statement: "SELECT 1", want: migratorext.SessionEffectNone},
		{statement: "EXPLAIN SELECT 1", want: migratorext.SessionEffectNone},
		{statement: "DESCRIBE TABLE t", want: migratorext.SessionEffectNone},
		{statement: "DESC t", want: migratorext.SessionEffectNone},
		{statement: "SHOW TABLES", want: migratorext.SessionEffectNone},
		{statement: "EXISTS TABLE t", want: migratorext.SessionEffectNone},
		{statement: "SET max_threads = 1", want: migratorext.SessionEffectShared},
		{statement: "EXECUTE AS app", want: migratorext.SessionEffectOnly},
		{statement: "EXECUTE AS app SELECT 1", want: migratorext.SessionEffectNone},
		{statement: "EXECUTE AS app INSERT INTO t VALUES (1)", want: migratorext.SessionEffectNone},
		{statement: "EXECUTE AS app CREATE TEMPORARY TABLE t (a Int32)", want: migratorext.SessionEffectMixed},
		{statement: "EXECUTE AS app SET max_threads = 1", want: migratorext.SessionEffectMixed},
	}
	for _, test := range tests {
		t.Run(test.statement, func(t *testing.T) {
			c := qt.New(t)
			got := clickhouse.Services().SessionEffects.SessionEffect(test.statement, significant(test.statement))
			c.Assert(got, qt.Equals, test.want)
		})
	}
}
