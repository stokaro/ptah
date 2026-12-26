package sqlserverbatch_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlserverbatch"
)

// TestExecText_HappyPath reads the text an EXEC of one string literal runs.
func TestExecText_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name      string
		statement string
		want      string
	}{
		{name: "EXEC of a literal", statement: "EXEC(N'COMMIT')", want: "COMMIT"},
		{name: "EXECUTE of a literal with no N and a semicolon", statement: "execute ( 'it''s' );", want: "it's"},
		{name: "sp_executesql", statement: "EXEC sp_executesql N'ROLLBACK'", want: "ROLLBACK"},
		{name: "sp_executesql with parameters", statement: "EXEC sp_executesql N'SELECT @p', N'@p int', @p = 1", want: "SELECT @p"},
		{name: "sp_executesql in brackets", statement: "EXEC [sys].[sp_executesql] N'COMMIT'", want: "COMMIT"},
		{name: "sp_executesql whose status is stored", statement: "EXEC @rc = sp_executesql N'COMMIT'", want: "COMMIT"},
		{name: "a concatenation of literals", statement: "EXEC(N'DROP' + ' TABLE dbo.x')", want: "DROP TABLE dbo.x"},
		{name: "a literal another user runs", statement: "EXEC('DROP TABLE x') AS USER = 'app'", want: "DROP TABLE x"},
		{name: "a literal with arguments", statement: "EXEC('SELECT ?', 1)", want: "SELECT ?"},
		{name: "a qualified sp_executesql with @stmt", statement: "EXEC master.sys.sp_executesql @stmt = N'DROP TABLE dbo.x'", want: "DROP TABLE dbo.x"},
		{name: "sp_executesql with @statement", statement: "EXEC sp_executesql @statement = N'COMMIT'", want: "COMMIT"},
		{name: "sp_executesql with a name of its own and parameters", statement: "EXEC sp_executesql @x = N'SELECT @a', @params = N'@a int', @a = 1", want: "SELECT @a"},
		{name: "sp_executesql in double quotes", statement: `EXEC "sys"."sp_executesql" N'COMMIT'`, want: "COMMIT"},
		{name: "sp_executesql with no EXEC", statement: "sp_executesql N'COMMIT'", want: "COMMIT"},
		{name: "a qualified sp_executesql with no EXEC", statement: "app..sp_executesql @stmt = N'COMMIT';", want: "COMMIT"},
		{name: "sp_executesql behind dots", statement: "EXEC ..sp_executesql N'COMMIT'", want: "COMMIT"},
		{name: "sp_executesql of a named server", statement: "EXEC srv.app.sys.sp_executesql N'COMMIT'", want: "COMMIT"},
		{name: "sp_executesql of a named server with no database", statement: "EXEC srv...sp_executesql N'COMMIT'", want: "COMMIT"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, ok := sqlserverbatch.ExecText(test.statement)
			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestExecText_FailurePath lists EXEC statements whose text the server
// computes or sends elsewhere, and statements that are no EXEC of text.
func TestExecText_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name      string
		statement string
	}{
		{name: "a variable", statement: "EXEC(@sql)"},
		{name: "a concatenation with a variable", statement: "EXEC(N'DROP TABLE ' + @name)"},
		{name: "a linked server", statement: "EXEC(N'COMMIT') AT remote"},
		{name: "sp_executesql of a variable", statement: "EXEC sp_executesql @sql"},
		{name: "sp_executesql of a concatenation", statement: "EXEC sp_executesql N'DROP ' + N'TABLE dbo.x'"},
		{name: "an N apart from its literal", statement: "EXEC(N 'COMMIT')"},
		{name: "a procedure", statement: "EXEC dbo.seed N'COMMIT'"},
		{name: "a procedure with no EXEC", statement: "dbo.seed N'COMMIT'"},
		{name: "a text in parentheses with no EXEC", statement: "(N'COMMIT')"},
		{name: "a statement that is no EXEC", statement: "SELECT N'COMMIT'"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, ok := sqlserverbatch.ExecText(test.statement)
			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}

// TestExecDatabase reads the server and the database in front of sp_executesql,
// where the text runs.
func TestExecDatabase(t *testing.T) {
	for _, test := range []struct{ name, statement, server, database string }{
		{"a database", "EXEC arch.sys.sp_executesql N'COMMIT'", "", "arch"},
		{"a database with no schema", "EXEC arch..sp_executesql N'COMMIT'", "", "arch"},
		{"a database in brackets", "EXEC @rc = [Arch DB].[sys].[sp_executesql] N'COMMIT'", "", "[Arch DB]"},
		{"a database behind a dot", "EXEC .arch.sys.sp_executesql N'COMMIT'", "", "arch"},
		{"a database with no EXEC", "arch.sys.sp_executesql N'COMMIT'", "", "arch"},
		{"a server and a database", "EXEC [srv\\one].arch.sys.sp_executesql N'COMMIT'", "[srv\\one]", "arch"},
		{"a server", "EXEC srv...sp_executesql N'COMMIT'", "srv", ""},
		{"a schema", "EXEC sys.sp_executesql N'COMMIT'", "", ""},
		{"no schema", "EXEC sp_executesql N'COMMIT'", "", ""},
		{"parentheses", "EXEC('COMMIT')", "", ""},
		{"another procedure", "EXEC arch.dbo.seed N'COMMIT'", "", ""},
		{"a statement that is no EXEC", "SELECT 1", "", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server, database := sqlserverbatch.ExecDatabase(test.statement)
			c.Assert(server, qt.Equals, test.server)
			c.Assert(database, qt.Equals, test.database)
		})
	}
}

// TestExecLiteral_HappyPath reads where a part of the text stands in the
// statement: inside the quotes and past any space before the EXEC, with each
// quote a literal doubles twice in the range, and what joins two literals
// inside a part that spans both.
func TestExecLiteral_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		text      string
		parts     []string
		want      []string
	}{
		{
			name: "EXEC with parentheses", statement: "EXEC(N'DROP TABLE dbo.x');",
			text: "DROP TABLE dbo.x", parts: []string{"DROP TABLE dbo.x", "TABLE", "x"}, want: []string{"DROP TABLE dbo.x", "TABLE", "x"},
		},
		{
			name: "sp_executesql after a space", statement: "  EXEC sp_executesql N'TRUNCATE TABLE t'",
			text: "TRUNCATE TABLE t", parts: []string{"TRUNCATE TABLE t"}, want: []string{"TRUNCATE TABLE t"},
		},
		{
			name: "a doubled quote", statement: "EXEC('SELECT ''a''; DROP TABLE t')",
			text: "SELECT 'a'; DROP TABLE t", parts: []string{"SELECT 'a'", "'a'", "DROP TABLE t"}, want: []string{"SELECT ''a''", "''a''", "DROP TABLE t"},
		},
		{
			name: "two literals", statement: "EXEC('SELECT 1; DROP ' + N'TABLE t')",
			text: "SELECT 1; DROP TABLE t", parts: []string{"SELECT 1", "DROP TABLE t", "TABLE t", "DROP "},
			want: []string{"SELECT 1", "DROP ' + N'TABLE t", "TABLE t", "DROP "},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			literal, ok := sqlserverbatch.ExecLiteral(test.statement)
			c.Assert(ok, qt.IsTrue)
			c.Assert(literal.Text, qt.Equals, test.text)
			got := make([]string, 0, len(test.parts))
			for _, part := range test.parts {
				start := strings.Index(literal.Text, part)
				from, to := literal.Range(start, start+len(part))
				got = append(got, test.statement[from:to])
			}
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestExecLiteral_FailurePath reads no literal where the EXEC runs text the
// server computes.
func TestExecLiteral_FailurePath(t *testing.T) {
	for _, statement := range []string{"EXEC(@sql)", "EXEC(N'SELECT 1' + @tail)", "EXEC('SELECT 1') AT remote", "DROP TABLE t"} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			literal, ok := sqlserverbatch.ExecLiteral(statement)
			c.Assert(ok, qt.IsFalse)
			c.Assert(literal.Text, qt.Equals, "")
		})
	}
}

// TestExecUnread_HappyPath reads what the literals of an EXEC spell where the
// server computes the rest of the text, or runs it elsewhere.
func TestExecUnread_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name, statement, want string
	}{
		{name: "a variable", statement: "EXEC(@sql)", want: "_"},
		{name: "a literal and a variable", statement: "EXEC(N'DROP TABLE ' + @name + ';')", want: "DROP TABLE _;"},
		{name: "sp_executesql of a variable", statement: "EXEC sp_executesql @stmt = @sql, N'@p int', @p = 1", want: "_"},
		{name: "a linked server", statement: "EXEC('DROP TABLE t') AT remote", want: ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, ok := sqlserverbatch.ExecUnread(test.statement)
			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestExecUnread_FailurePath reports no EXEC whose text the statement writes
// whole, and no other statement.
func TestExecUnread_FailurePath(t *testing.T) {
	for _, statement := range []string{"EXEC('DROP TABLE t')", "EXEC dbo.seed @table", "EXEC @rc = dbo.seed", "SELECT 1"} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got, ok := sqlserverbatch.ExecUnread(statement)
			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}

func TestCalledProcedure_HappyPath(t *testing.T) {
	tests := []struct {
		text string
		want []string
	}{
		{text: "EXEC load_rows", want: []string{"load_rows"}},
		{text: "EXECUTE @result = dbo.load_rows 1, @b = 2;", want: []string{"dbo", "load_rows"}},
		{text: "EXEC app.[dbo].[load]]rows] 1", want: []string{"app", "dbo", "load]rows"}},
		{text: `EXEC "load rows"`, want: []string{"load rows"}},
		{text: "dbo.load_rows 1", want: []string{"dbo", "load_rows"}},
		{text: "INSERT INTO led (v) EXEC dbo.load_rows 1", want: []string{"dbo", "load_rows"}},
	}
	for _, test := range tests {
		t.Run(test.text, func(t *testing.T) {
			c := qt.New(t)
			name, ok := sqlserverbatch.CalledProcedure(test.text)
			c.Assert(ok, qt.IsTrue)
			c.Assert(name, qt.DeepEquals, test.want)
		})
	}
}

func TestCalledProcedure_FailurePath(t *testing.T) {
	for _, text := range []string{
		"EXEC(N'SELECT 1')",
		"EXEC @procedure 1",
		"EXECUTE AS USER = 'low'",
		"INSERT INTO led VALUES (1)",
		"INSERT INTO led EXEC(N'SELECT 1')",
		"EXEC load_rows; EXEC load_rows",
		"IF 1 = 1 EXEC load_rows",
		"BEGIN EXEC load_rows; END",
	} {
		t.Run(text, func(t *testing.T) {
			c := qt.New(t)
			name, ok := sqlserverbatch.CalledProcedure(text)
			c.Assert(ok, qt.IsFalse)
			c.Assert(name, qt.HasLen, 0)
		})
	}
}
