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
