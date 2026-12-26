package lintscan_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/internal/lintscan"
)

// blockLine is one statement of a DO block, with its line and whether the
// block builds it when it runs.
type blockLine struct {
	SQL     string
	Line    int
	Partial bool
}

// doBlock reads the one statement sql holds as a DO block of dialect.
func doBlock(c *qt.C, dialect, sql string) ([]blockLine, string) {
	c.Helper()
	mode := lintscan.ForDialect(dialect)
	statements := lintscan.Split(sql, mode)
	c.Assert(statements, qt.HasLen, 1)
	block, ok := mode.Carries(statements[0])
	c.Assert(ok, qt.IsTrue)
	lines := make([]blockLine, 0, len(block.Statements))
	for _, stmt := range block.Statements {
		lines = append(lines, blockLine{SQL: stmt.SQL, Line: stmt.Line, Partial: stmt.Partial})
	}
	return lines, block.Unread
}

// The statements a PL/pgSQL body runs are its SQL statements, wherever a
// branch, a loop or a nested block holds them. The conditions, the variables
// and the statements of PL/pgSQL itself are none.
func TestDoBlock_ReadsTheStatementsOfTheBody(t *testing.T) {
	drop := func(line int) []blockLine { return []blockLine{{SQL: "DROP TABLE users", Line: line}} }
	for _, test := range []struct {
		name string
		body string
		want []blockLine
	}{
		{name: "one statement", body: "BEGIN DROP TABLE users; END", want: drop(1)},
		{name: "a final semicolon", body: "BEGIN DROP TABLE users; END;", want: drop(1)},
		{name: "no semicolon at the end of the text", body: "BEGIN DROP TABLE users", want: drop(1)},
		{name: "a line of its own", body: "\nBEGIN\n  DROP TABLE users;\nEND\n", want: drop(3)},
		{name: "a DECLARE section", body: "DECLARE n int := 1; c CURSOR FOR SELECT 1; BEGIN DROP TABLE users; END", want: drop(1)},
		{name: "a nested block with its own DECLARE", body: "BEGIN DECLARE n int; BEGIN DROP TABLE users; END; END", want: drop(1)},
		{name: "a label", body: "<<main>> BEGIN <<inner>> BEGIN DROP TABLE users; END inner; END main", want: drop(1)},
		{name: "IF", body: "BEGIN IF EXISTS (SELECT 1) THEN DROP TABLE users; END IF; END", want: drop(1)},
		{name: "ELSIF and ELSE", body: "BEGIN IF a THEN SELECT 1; ELSIF b THEN DROP TABLE users; ELSE SELECT 2; END IF; END",
			want: []blockLine{{SQL: "SELECT 1", Line: 1}, {SQL: "DROP TABLE users", Line: 1}, {SQL: "SELECT 2", Line: 1}}},
		{name: "a CASE expression in a condition", body: "BEGIN IF CASE WHEN a THEN b ELSE c END THEN DROP TABLE users; END IF; END", want: drop(1)},
		{name: "a CASE statement", body: "BEGIN CASE n WHEN 1 THEN DROP TABLE users; ELSE NULL; END CASE; END", want: drop(1)},
		{name: "a searched CASE statement", body: "BEGIN CASE WHEN a THEN DROP TABLE users; END CASE; END", want: drop(1)},
		{name: "LOOP", body: "BEGIN LOOP DROP TABLE users; EXIT WHEN a; END LOOP; END", want: drop(1)},
		{name: "WHILE", body: "BEGIN WHILE a < 1 LOOP DROP TABLE users; END LOOP; END", want: drop(1)},
		{name: "FOR over a range", body: "BEGIN FOR i IN REVERSE 3..1 LOOP DROP TABLE users; END LOOP; END", want: drop(1)},
		{name: "FOR over a query", body: "BEGIN FOR r IN SELECT 1 LOOP DROP TABLE users; END LOOP; END", want: drop(1)},
		{name: "FOR over a query that deletes", body: "BEGIN FOR r IN DELETE FROM users RETURNING * LOOP NULL; END LOOP; END",
			want: []blockLine{{SQL: "DELETE FROM users RETURNING *", Line: 1}}},
		{name: "FOREACH", body: "BEGIN FOREACH x IN ARRAY list LOOP DROP TABLE users; END LOOP; END", want: drop(1)},
		{name: "an exception handler", body: "BEGIN NULL; EXCEPTION WHEN undefined_table OR others THEN DROP TABLE users; END", want: drop(1)},
		{name: "a DO block on a later line", body: "\nBEGIN\n EXECUTE 'DO $x$\n\nBEGIN DROP TABLE users; END$x$';\nEND",
			want: []blockLine{{SQL: "DO $x$\n\nBEGIN DROP TABLE users; END$x$", Line: 3}, {SQL: "DROP TABLE users", Line: 3}}},
		{name: "a query into a variable", body: "BEGIN SELECT count(*) INTO n FROM users; END",
			want: []blockLine{{SQL: "SELECT count(*) INTO n FROM users", Line: 1}}},
		{name: "a function with a SQL body", body: "BEGIN CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END; DROP TABLE users; END",
			want: []blockLine{
				{SQL: "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END", Line: 1},
				{SQL: "DROP TABLE users", Line: 1},
			}},

		{name: "an option of the block", body: "#variable_conflict use_column\nBEGIN DROP TABLE users; END", want: drop(2)},
		{name: "an option on the line of the quote", body: " #print_strict_params on\n DECLARE n int; BEGIN DROP TABLE users; END", want: drop(2)},
		{name: "an operator with a number sign", body: "BEGIN n := a # b; IF a #> b THEN DROP TABLE users; END IF; END", want: drop(1)},
		{name: "a loop over a query that names the word loop", body: "BEGIN FOR r IN (SELECT t.loop AS a FROM t) LOOP DROP TABLE users; END LOOP; END", want: drop(1)},
		{name: "an assignment to a quoted name", body: "BEGIN \"n\" := 1; DROP TABLE users; END", want: drop(1)},
		{name: "an assignment", body: "BEGIN drop := 1; truncate = 2; r.x := 3; a[1] := 4; n := drop + 1; END", want: make([]blockLine, 0)},
		{name: "a message", body: "BEGIN RAISE NOTICE 'DROP TABLE users'; ASSERT a, 'DROP TABLE users'; END", want: make([]blockLine, 0)},
		{name: "a comment", body: "BEGIN -- DROP TABLE users;\n /* DROP TABLE users; */ NULL; END", want: make([]blockLine, 0)},
		{name: "a variable's value", body: "DECLARE s text := 'DROP TABLE users'; BEGIN PERFORM length(s); END", want: make([]blockLine, 0)},
		{name: "the end of a transaction", body: "BEGIN COMMIT; ROLLBACK; RETURN; END", want: make([]blockLine, 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, unread := doBlock(c, platform.Postgres, "DO $$"+test.body+"$$;")

			c.Assert(got, qt.DeepEquals, test.want)
			c.Assert(unread, qt.Equals, "")
		})
	}
}

// The body is a string, in any form the engine has, and LANGUAGE stands before
// it or after it.
func TestDoBlock_ReadsEverySpellingOfTheBody(t *testing.T) {
	for _, test := range []struct {
		name    string
		dialect string
		sql     string
		want    blockLine
	}{
		{name: "a tagged dollar quote", dialect: platform.Postgres, sql: "DO $do$ BEGIN DROP TABLE users; END $do$", want: blockLine{SQL: "DROP TABLE users", Line: 1}},
		{name: "a string", dialect: platform.Postgres, sql: "DO '\nBEGIN DROP TABLE \"it''s\"; END'", want: blockLine{SQL: `DROP TABLE "it's"`, Line: 2}},
		{name: "an escape string", dialect: platform.Postgres, sql: `DO E'BEGIN\n DROP TABLE users; END'`, want: blockLine{SQL: "DROP TABLE users", Line: 1}},
		{name: "a comment before the body", dialect: platform.Postgres, sql: "DO /* 'x' */\n$$BEGIN DROP TABLE users; END$$", want: blockLine{SQL: "DROP TABLE users", Line: 2}},
		{name: "LANGUAGE before the body", dialect: platform.Postgres, sql: "do language 'plpgsql' $$BEGIN DROP TABLE users; END$$", want: blockLine{SQL: "DROP TABLE users", Line: 1}},
		{name: "LANGUAGE after the body", dialect: platform.Postgres, sql: "DO $$BEGIN DROP TABLE users; END$$ LANGUAGE PLpgSQL", want: blockLine{SQL: "DROP TABLE users", Line: 1}},
		{name: "CockroachDB", dialect: platform.CockroachDB, sql: "DO $$BEGIN DROP TABLE users; END$$", want: blockLine{SQL: "DROP TABLE users", Line: 1}},
		{name: "YugabyteDB", dialect: platform.YugabyteDB, sql: "DO $$BEGIN DROP TABLE users; END$$", want: blockLine{SQL: "DROP TABLE users", Line: 1}},
		{name: "no dialect", dialect: "", sql: "DO $$BEGIN DROP TABLE users; END$$", want: blockLine{SQL: "DROP TABLE users", Line: 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, unread := doBlock(c, test.dialect, test.sql)

			c.Assert(got, qt.DeepEquals, []blockLine{test.want})
			c.Assert(unread, qt.Equals, "")
		})
	}
}

// EXECUTE runs a string. A literal says what it holds, and text the block
// builds says it in part: the statement keeps the words the literals spell,
// and the block is unread.
func TestDoBlock_ReadsWhatExecuteRuns(t *testing.T) {
	const dynamic = "runs SQL it builds when it runs"
	for _, test := range []struct {
		name   string
		text   string
		want   []blockLine
		unread string
	}{
		{name: "a literal", text: "'DROP TABLE users'", want: []blockLine{{SQL: "DROP TABLE users", Line: 1}}},
		{name: "a doubled quote", text: `'DROP TABLE "it''s"'`, want: []blockLine{{SQL: `DROP TABLE "it's"`, Line: 1}}},
		{name: "several statements", text: "'DROP TABLE a; DROP TABLE b'", want: []blockLine{{SQL: "DROP TABLE a", Line: 1}, {SQL: "DROP TABLE b", Line: 1}}},
		{name: "joined literals", text: "('DROP TABLE ' || ('us' || 'ers'))", want: []blockLine{{SQL: "DROP TABLE users", Line: 1}}},
		{name: "parameters and a target", text: "'DELETE FROM users WHERE id = $1' INTO n USING 7", want: []blockLine{{SQL: "DELETE FROM users WHERE id = $1", Line: 1}}},
		{name: "a DO block", text: "'DO $x$BEGIN DROP TABLE users; END$x$'",
			want: []blockLine{{SQL: "DO $x$BEGIN DROP TABLE users; END$x$", Line: 1}, {SQL: "DROP TABLE users", Line: 1}}},

		{name: "a DO block that builds its text", text: "'DO $x$BEGIN EXECUTE ''DROP TABLE '' || t; END$x$'",
			want:   []blockLine{{SQL: "DO $x$BEGIN EXECUTE 'DROP TABLE ' || t; END$x$", Line: 1}, {SQL: "DROP TABLE _", Line: 1, Partial: true}},
			unread: dynamic},
		{name: "a DO block of which a part is built", text: "'DO $x$BEGIN DROP TABLE users; END$x$ LANGUAGE ' || l",
			want: []blockLine{
				{SQL: "DO $x$BEGIN DROP TABLE users; END$x$ LANGUAGE _", Line: 1, Partial: true},
			}, unread: dynamic},

		{name: "a joined name", text: "'DROP TABLE ' || quote_ident(t.name) || ' CASCADE'",
			want: []blockLine{{SQL: "DROP TABLE _ CASCADE", Line: 1, Partial: true}}, unread: dynamic},
		{name: "a format", text: "format('ALTER TABLE %I.%2$I DROP COLUMN %s DEFAULT %L -- 100%%', a, b, c, d)",
			want: []blockLine{{SQL: "ALTER TABLE _._ DROP COLUMN _ DEFAULT '_'", Line: 1, Partial: true}}, unread: dynamic},
		{name: "a format of literals", text: "format('ALTER TABLE %2$I.%1$I DROP COLUMN %s DEFAULT %L -- 100%%', 'T', 'app', 'c')",
			want: []blockLine{{SQL: `ALTER TABLE app."T" DROP COLUMN app DEFAULT 'c'`, Line: 1}}},
		{name: "a format whose width is an argument", text: "format('DROP TABLE %*s', 5, 'users')",
			want: []blockLine{{SQL: "DROP TABLE _", Line: 1, Partial: true}}, unread: dynamic},
		{name: "a quoted literal", text: "'DROP TABLE ' || quote_ident('Users') || ' -- ' || quote_literal('it''s')",
			want: []blockLine{{SQL: `DROP TABLE "Users"`, Line: 1}}},
		{name: "concat", text: "concat('DROP TABLE ', 'us', 'ers')", want: []blockLine{{SQL: "DROP TABLE users", Line: 1}}},
		{name: "a cast", text: "(x)::text || ' TABLE'", want: []blockLine{{SQL: "_ TABLE", Line: 1, Partial: true}}, unread: dynamic},
		{name: "a variable", text: "statement", want: make([]blockLine, 0), unread: dynamic},
		{name: "a function", text: "build('DROP TABLE users')", want: make([]blockLine, 0), unread: dynamic},
		{name: "nothing", text: "", want: make([]blockLine, 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, unread := doBlock(c, platform.Postgres, "DO $$ BEGIN EXECUTE "+test.text+"; END $$")

			c.Assert(got, qt.DeepEquals, test.want)
			c.Assert(unread, qt.Equals, test.unread)
		})
	}
}

// The rows of a loop come from an EXECUTE too.
func TestDoBlock_ReadsTheExecuteOfALoop(t *testing.T) {
	c := qt.New(t)

	got, unread := doBlock(c, platform.Postgres, "DO $$ BEGIN FOR r IN EXECUTE 'DELETE FROM users RETURNING id' LOOP NULL; END LOOP; END $$")

	c.Assert(got, qt.DeepEquals, []blockLine{{SQL: "DELETE FROM users RETURNING id", Line: 1}})
	c.Assert(unread, qt.Equals, "")
}

// A body in another language is not read, and the block says which language.
func TestDoBlock_NamesALanguageItDoesNotRead(t *testing.T) {
	c := qt.New(t)

	got, unread := doBlock(c, platform.Postgres, `DO $$plpy.execute("DROP TABLE users")$$ LANGUAGE plpython3u`)

	c.Assert(got, qt.HasLen, 0)
	c.Assert(unread, qt.Equals, "is written in plpython3u")
}

// A comment above a statement in the body is the statement's, and so is one
// above the EXECUTE that runs it.
func TestDoBlock_KeepsTheCommentsAboveAStatement(t *testing.T) {
	c := qt.New(t)
	mode := lintscan.ForDialect(platform.Postgres)
	statements := lintscan.Split("DO $$ BEGIN\n-- first\nDROP TABLE a;\n-- second\nEXECUTE '-- third\nDROP TABLE b';\nDROP TABLE c;\n-- fourth\nEXECUTE 'DO $x$BEGIN DROP TABLE d; END$x$';\nEND $$", mode)
	c.Assert(statements, qt.HasLen, 1)

	block, ok := mode.Carries(statements[0])

	c.Assert(ok, qt.IsTrue)
	c.Assert(block.Statements, qt.HasLen, 5)
	c.Assert(block.Statements[0].Comments, qt.DeepEquals, []string{"-- first"})
	c.Assert(block.Statements[1].Comments, qt.DeepEquals, []string{"-- second", "-- third"})
	c.Assert(block.Statements[2].Comments, qt.HasLen, 0)
	c.Assert(block.Statements[4].SQL, qt.Equals, "DROP TABLE d")
	c.Assert(block.Statements[4].Comments, qt.DeepEquals, []string{"-- fourth"})
}

// A statement that is no DO block, on an engine that has one or not, holds none.
func TestDoBlock_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, dialect, sql string }{
		{"another statement", platform.Postgres, "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql AS $$BEGIN DROP TABLE users; END$$"},
		{"no body", platform.Postgres, "DO"},
		{"a body with no closing quote", platform.Postgres, "DO 'BEGIN DROP TABLE users; END"},
		{"MySQL's DO", platform.MySQL, "DO 'BEGIN DROP TABLE users; END'"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			mode := lintscan.ForDialect(test.dialect)
			statements := lintscan.Split(test.sql, mode)
			c.Assert(statements, qt.HasLen, 1)

			block, ok := mode.Carries(statements[0])

			c.Assert(ok, qt.IsFalse)
			c.Assert(block, qt.DeepEquals, lintscan.Carried{})
		})
	}
}

// FuzzDoBlock reads any body to its end.
func FuzzDoBlock(f *testing.F) {
	for _, body := range []string{
		"BEGIN DROP TABLE users; END", "CASE", "FOR", "<<", "EXECUTE ((x)::text || format('%", "DECLARE BEGIN IF CASE THEN",
		"EXECUTE 'DO ''EXECUTE ''''x'''' ''' INTO", "FOR r IN EXECUTE LOOP", "WHEN ) THEN", "EXECUTE ( || ) USING",
	} {
		f.Add(body)
	}
	f.Fuzz(func(t *testing.T, body string) {
		c := qt.New(t)
		mode := lintscan.ForDialect(platform.Postgres)
		quoted := "'" + strings.ReplaceAll(body, "'", "''") + "'"

		block, _ := mode.Carries(lintext.Statement{SQL: "DO " + quoted, Words: []string{"DO", quoted}})

		c.Assert(len(block.Statements) <= len(body), qt.IsTrue)
	})
}
