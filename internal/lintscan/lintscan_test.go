package lintscan_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/core/ptaherr"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/lintscan"
)

// commentsOf is the comments above each statement of sql under mode.
func commentsOf(sql string, mode lintscan.Mode) [][]string {
	var comments [][]string
	for _, statement := range lintscan.Split(sql, mode) {
		comments = append(comments, statement.Comments)
	}
	return comments
}

// A statement's comments are the ones directly above it: a blank line
// detaches a comment, and a comment on the line the previous statement ends
// on is that statement's.
func TestSplit_Comments(t *testing.T) {
	for _, test := range []struct {
		name string
		sql  string
		want [][]string
	}{
		{"directly above", "-- a\n-- b\nDROP TABLE t;", [][]string{{"-- a", "-- b"}}},
		{"detached by a blank line", "-- a\n\nDROP TABLE t;", [][]string{nil}},
		{"the blank line between two", "-- a\n\n-- b\nDROP TABLE t;", [][]string{{"-- b"}}},
		{"on the previous statement's line", "DROP TABLE a; -- a\nDROP TABLE b;", [][]string{nil, nil}},
		{"inside a statement", "DROP -- a\nTABLE t;", [][]string{nil}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(commentsOf(test.sql, lintscan.ForDialect("postgres")), qt.DeepEquals, test.want)
		})
	}
}

// The dialect decides what is a comment and where a statement ends: '#'
// starts a comment on MySQL and is an operator elsewhere, a dollar-quoted
// body keeps its semicolons on PostgreSQL, and an E'...' string keeps an
// escaped quote on the engines whose descriptor states escape strings, while
// elsewhere, and in a standard string, a backslash is an ordinary character.
// A dollar-quote tag follows the migrator's lexer: ClickHouse 26.10 reads
// `$1abc$` as a heredoc tag and a tag nothing closes as part of a name, and
// PostgreSQL 19 and ClickHouse 26.10 both read `a$b$` as a name.
func TestSplit_FollowsTheDialect(t *testing.T) {
	for _, test := range []struct {
		name, dialect, sql string
		want               []string
	}{
		{"a MySQL hash comment", "mysql", "# x;\nDROP TABLE t;", []string{"DROP TABLE t"}},
		{"a hash elsewhere", "", "SELECT a #> b; DROP TABLE t;", []string{"SELECT a #> b", "DROP TABLE t"}},
		{"a PostgreSQL dollar-quoted body", "postgres", "CREATE FUNCTION f() RETURNS int AS $$ SELECT 1; $$ LANGUAGE sql; DROP TABLE t;",
			[]string{"CREATE FUNCTION f() RETURNS int AS $$ SELECT 1; $$ LANGUAGE sql", "DROP TABLE t"}},
		{"a ClickHouse heredoc whose tag starts with a digit", "clickhouse", "SELECT $1abc$x; y$1abc$; DROP TABLE t;",
			[]string{"SELECT $1abc$x; y$1abc$", "DROP TABLE t"}},
		{"a ClickHouse tag nothing closes", "clickhouse", "SELECT 1 AS $ab$; DROP TABLE t;",
			[]string{"SELECT 1 AS $ab$", "DROP TABLE t"}},
		{"a PostgreSQL tag nothing closes", "postgres", "SELECT 1 AS $ab$; DROP TABLE t;",
			[]string{"SELECT 1 AS $ab$; DROP TABLE t;"}},
		{"a dollar sign inside a PostgreSQL name", "postgres", "SELECT 1 AS a$b$; DROP TABLE t; -- $b$",
			[]string{"SELECT 1 AS a$b$", "DROP TABLE t"}},
		{"a dollar sign inside a name with no dialect", "", "SELECT 1 AS a$b$; DROP TABLE t; -- $b$",
			[]string{"SELECT 1 AS a$b$", "DROP TABLE t"}},
		{"a PostgreSQL escape string", "postgres", `INSERT INTO t VALUES (E'a\';COMMIT;'); DROP TABLE t;`,
			[]string{`INSERT INTO t VALUES (E'a\';COMMIT;')`, "DROP TABLE t"}},
		{"a lowercase CockroachDB escape string", "cockroachdb", `SELECT e'\'';DROP TABLE t;`,
			[]string{`SELECT e'\''`, "DROP TABLE t"}},
		{"a YugabyteDB escape string", "yugabytedb", `SELECT E'it\'s';DROP TABLE t;`,
			[]string{`SELECT E'it\'s'`, "DROP TABLE t"}},
		{"a PostgreSQL standard string", "postgres", `SELECT 'C:\'; DROP TABLE t;`,
			[]string{`SELECT 'C:\'`, "DROP TABLE t"}},
		{"a word ending in E before a string", "postgres", `SELECT typE'a\'; DROP TABLE t;`,
			[]string{`SELECT typE'a\'`, "DROP TABLE t"}},
		{"a number before an escape string", "postgres", `SELECT 1E'a\'; COMMIT;'; DROP TABLE t;`,
			[]string{`SELECT 1E'a\'; COMMIT;'`, "DROP TABLE t"}},
		{"a number before E on SQLite", "sqlite", `SELECT 1E'a\'; DROP TABLE t;`, []string{`SELECT 1E'a\'`, "DROP TABLE t"}},
		{"E on SQLite", "sqlite", `SELECT E'a\'; DROP TABLE t;`, []string{`SELECT E'a\'`, "DROP TABLE t"}},
		{"E with no dialect", "", `SELECT E'a\'; DROP TABLE t;`, []string{`SELECT E'a\'`, "DROP TABLE t"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var texts []string
			for _, statement := range lintscan.Split(test.sql, lintscan.ForDialect(test.dialect)) {
				texts = append(texts, statement.SQL)
			}
			c.Assert(texts, qt.DeepEquals, test.want)
		})
	}
}

// TestSplit_ReadsADollarSignAsTheMigratorDoes splits each text as the
// migrator's splitter does. A dollar sign inside a name, as in a1$b$ or
// _1$b$, opens nothing, and one right after a number or a closing tag can
// open a string: PostgreSQL 19 and CockroachDB v26.4.1 read 1$a$ as the number
// 1 and a string, ClickHouse 26.10 and 24.10 read a heredoc there, and
// ClickHouse 26.10 reads $a$p$a$$b$q$b$ as two heredocs. On the PostgreSQL
// family a parameter ends with its digits, so PostgreSQL 19 reads a string
// right after $1.
// On Oracle a conditional compilation directive's $END is a word of its own
// to both scanners and closes no block, a parenthesis holds a parameter, whose
// CAST's AS opens no block, and a call spec keeps its semicolon.
func TestSplit_ReadsADollarSignAsTheMigratorDoes(t *testing.T) {
	for _, test := range []struct {
		name, dialect, sql string
		want               []string
	}{
		{"a PostgreSQL string after a number", "postgres", "SELECT 1$a$, 2 AS c; SELECT 3 AS d $a$; DROP TABLE t;",
			[]string{"SELECT 1$a$, 2 AS c; SELECT 3 AS d $a$", "DROP TABLE t"}},
		{"a CockroachDB string after a number", "cockroachdb", "SELECT 1$a$, 2 AS c; SELECT 3 AS d $a$; DROP TABLE t;",
			[]string{"SELECT 1$a$, 2 AS c; SELECT 3 AS d $a$", "DROP TABLE t"}},
		{"a ClickHouse heredoc after a number", "clickhouse", "SELECT 1$a$x; y$a$; DROP TABLE t;",
			[]string{"SELECT 1$a$x; y$a$", "DROP TABLE t"}},
		{"a ClickHouse heredoc after another", "clickhouse", "SELECT $a$p;$a$$b$q;$b$; DROP TABLE t;",
			[]string{"SELECT $a$p;$a$$b$q;$b$", "DROP TABLE t"}},
		{"a ClickHouse heredoc that holds a statement", "clickhouse", "SELECT 1$a$; DROP TABLE t; SELECT $a$x$a$;",
			[]string{"SELECT 1$a$; DROP TABLE t; SELECT $a$x$a$"}},
		{"a ClickHouse name that begins at a sign", "clickhouse", "SELECT 1 AS $1$b$; DROP TABLE t; SELECT $b$;",
			[]string{"SELECT 1 AS $1$b$", "DROP TABLE t", "SELECT $b$"}},
		{"a digit inside a name", "postgres", "SELECT 1 AS a1$b$; DROP TABLE t; SELECT '$b$';",
			[]string{"SELECT 1 AS a1$b$", "DROP TABLE t", "SELECT '$b$'"}},
		{"a name that begins with an underscore", "postgres", "SELECT 1 AS _1$b$; DROP TABLE t; SELECT '$b$';",
			[]string{"SELECT 1 AS _1$b$", "DROP TABLE t", "SELECT '$b$'"}},
		{"a PostgreSQL quote after a parameter", "postgres", "SELECT $1$b$; DROP TABLE t; $b$; DROP TABLE u;",
			[]string{"SELECT $1$b$; DROP TABLE t; $b$", "DROP TABLE u"}},
		{"a CockroachDB quote after a parameter", "cockroachdb", "SELECT $1$b$; DROP TABLE t; $b$; DROP TABLE u;",
			[]string{"SELECT $1$b$; DROP TABLE t; $b$", "DROP TABLE u"}},
		{"a ClickHouse digit inside a name", "clickhouse", "SELECT 1 AS a1$b$; DROP TABLE t; SELECT '$b$';",
			[]string{"SELECT 1 AS a1$b$", "DROP TABLE t", "SELECT '$b$'"}},
		{"a PL/SQL conditional compilation directive", "oracle",
			"CREATE PROCEDURE p IS\nBEGIN\n  $IF TRUE $THEN NULL; $END\n  NULL;\nEND;\nDROP TABLE t;",
			[]string{"CREATE PROCEDURE p IS\nBEGIN\n  $IF TRUE $THEN NULL; $END\n  NULL;\nEND;", "DROP TABLE t"}},
		{"a PL/SQL call spec, which keeps its semicolon", "oracle",
			"CREATE FUNCTION jf RETURN NUMBER AS LANGUAGE JAVA NAME 'X.f() return int';\nDROP TABLE t;",
			[]string{"CREATE FUNCTION jf RETURN NUMBER AS LANGUAGE JAVA NAME 'X.f() return int';", "DROP TABLE t"}},
		{"a CAST in a PL/SQL parameter's default", "oracle",
			"CREATE PACKAGE ps AS\n  FUNCTION f(p NUMBER DEFAULT CAST(1 AS NUMBER)) RETURN NUMBER;\nEND ps;\nDROP TABLE t;",
			[]string{"CREATE PACKAGE ps AS\n  FUNCTION f(p NUMBER DEFAULT CAST(1 AS NUMBER)) RETURN NUMBER;\nEND ps;", "DROP TABLE t"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var texts []string
			for _, statement := range lintscan.Split(test.sql, lintscan.ForDialect(test.dialect)) {
				texts = append(texts, statement.SQL)
			}
			c.Assert(texts, qt.DeepEquals, test.want)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, test.dialect), qt.DeepEquals, test.want)
		})
	}
}

// TestSplit_ReadsClickHouseTextAsTheMigratorDoes splits ClickHouse text as
// the migrator's splitter does, with the server's lexical rules. Measured on
// 26.11 and 24.10: a block comment holds block comments, so
// `SELECT 1 /* /* */ , 2 */` returns one column; a line comment runs to a line
// feed, so `SELECT 1 -- x\r, 2` returns one column; and a typographic quote
// holds a semicolon, so `SELECT ‘a; b’ AS “x; y”` returns the string a; b
// under the name x; y. A scanner that reads any of them otherwise lints a
// statement nothing runs, or skips one the server runs.
func TestSplit_ReadsClickHouseTextAsTheMigratorDoes(t *testing.T) {
	for _, test := range []struct {
		name, sql string
		want      []string
	}{
		{"a statement inside a nested comment", "SELECT 1 /* a /* b */ ; DROP TABLE c; */ + 2;\nDROP TABLE t;",
			[]string{"SELECT 1 /* a /* b */ ; DROP TABLE c; */ + 2", "DROP TABLE t"}},
		{"a statement after a carriage return in a line comment", "SELECT 1 -- a\rDROP TABLE c;\nDROP TABLE t;",
			[]string{"SELECT 1 -- a\rDROP TABLE c;\nDROP TABLE t"}},
		{"a semicolon inside a typographic string", "SELECT \u2018a; DROP TABLE c\u2019;\nDROP TABLE t;",
			[]string{"SELECT \u2018a; DROP TABLE c\u2019", "DROP TABLE t"}},
		{"a semicolon inside a typographic name", "SELECT 1 AS \u201ca; DROP TABLE c\u201d;\nDROP TABLE t;",
			[]string{"SELECT 1 AS \u201ca; DROP TABLE c\u201d", "DROP TABLE t"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var texts []string
			for _, statement := range lintscan.Split(test.sql, lintscan.ForDialect("clickhouse")) {
				texts = append(texts, statement.SQL)
			}
			c.Assert(texts, qt.DeepEquals, test.want)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, "clickhouse"), qt.DeepEquals, test.want)
		})
	}
}

// A statement carries every form rules read.
func TestSplit_Forms(t *testing.T) {
	c := qt.New(t)

	statements := lintscan.Split("\n  drop /* x */ table \"Users\";", lintscan.ForDialect("postgres"))

	c.Assert(statements, qt.DeepEquals, []lintext.Statement{{
		Start: 3, End: 29, Line: 2, SQL: `drop /* x */ table "Users"`, Canonical: `DROP TABLE "Users"`,
		Words: []string{"DROP", "TABLE", `"Users"`}, SourceWords: []string{"drop", "table", `"Users"`},
	}})
}

// The splitter splits every source of a request for its own dialect.
func TestSplitter_SplitStatements_HappyPath(t *testing.T) {
	c := qt.New(t)
	request := lintext.SplitRequest{Target: "mysql", Sources: []lintext.Source{{Name: "1.up.sql", SQL: "# a;\nDROP TABLE t;"}, {Name: "2.up.sql"}}}

	result, err := lintscan.Splitter{Dialect: "mysql"}.SplitStatements(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Files, qt.HasLen, 2)
	c.Assert(result.Files[0], qt.HasLen, 1)
	c.Assert(result.Files[0][0].Comments, qt.DeepEquals, []string{"# a;"})
	c.Assert(result.Files[1], qt.HasLen, 0)
	c.Assert(lintext.ValidateSplit(request, result), qt.IsNil)
}

func TestSplitter_SplitStatements_FailurePath(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, test := range []struct {
		name     string
		ctx      context.Context
		splitter lintscan.Splitter
		wantIs   error
	}{
		{"another target", context.Background(), lintscan.Splitter{Dialect: "postgres"}, ptaherr.ErrUnsupportedDialect},
		{"no dialect", context.Background(), lintscan.Splitter{}, ptaherr.ErrUnsupportedDialect},
		{"cancellation", canceled, lintscan.Splitter{Dialect: "mysql"}, context.Canceled},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := test.splitter.SplitStatements(test.ctx, lintext.SplitRequest{Target: "mysql", Sources: []lintext.Source{{SQL: "DROP TABLE t;"}}})

			c.Assert(err, qt.ErrorIs, test.wantIs)
			c.Assert(result, qt.DeepEquals, lintext.SplitResult{})
		})
	}
}

// splitStatement is the part of a split statement the batch tests compare.
type splitStatement struct {
	SQL      string
	Line     int
	Comments []string
}

// A GO on a line of its own ends a SQL Server batch, and the statement in it,
// as the migrator's splitter ends them. A statement-bodied trigger therefore
// ends at the GO rather than taking the DROP TABLE after it into its body; a
// count and a comment on the GO line belong to no statement; and a comment on
// the line after the GO is the next statement's. Read as a word, GO opened the
// next statement, and no rule saw a DROP TABLE behind one.
func TestSplit_EndsABatchAtTheSeparator(t *testing.T) {
	for _, test := range []struct {
		name, dialect, sql string
		want               []splitStatement
	}{
		{
			name:    "SQL Server",
			dialect: "sqlserver",
			sql: "CREATE TRIGGER trg ON t AFTER INSERT AS SET NOCOUNT ON;\nGO\nDROP TABLE users;\n" +
				"  go 2 -- twice\n-- audit\nDROP TABLE audit\nGO",
			want: []splitStatement{
				{SQL: "CREATE TRIGGER trg ON t AFTER INSERT AS SET NOCOUNT ON;", Line: 1},
				{SQL: "DROP TABLE users", Line: 3},
				{SQL: "DROP TABLE audit", Line: 6, Comments: []string{"-- audit"}},
			},
		},
		{
			name:    "a GO that shares its line is a word",
			dialect: "sqlserver",
			sql:     "SELECT 1 AS GO;\nDROP TABLE users;",
			want:    []splitStatement{{SQL: "SELECT 1 AS GO", Line: 1}, {SQL: "DROP TABLE users", Line: 2}},
		},
		{
			name:    "a dialect without a separator",
			dialect: "postgres",
			sql:     "SELECT 1;\nGO\nDROP TABLE users;",
			want:    []splitStatement{{SQL: "SELECT 1", Line: 1}, {SQL: "GO\nDROP TABLE users", Line: 2}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var got []splitStatement

			for _, statement := range lintscan.Split(test.sql, lintscan.ForDialect(test.dialect)) {
				got = append(got, splitStatement{SQL: statement.SQL, Line: statement.Line, Comments: statement.Comments})
			}

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}
