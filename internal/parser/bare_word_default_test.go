package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/parser"
)

// parseBareWordDefault parses sql as dialect and returns the default of the
// first column of its first statement, or of the column its ALTER TABLE adds
// or changes.
func parseBareWordDefault(c *qt.C, dialect, sql string) (*ast.DefaultValue, error) {
	c.Helper()
	statements, err := parser.NewParser(sql, parser.WithDialect(dialect), parser.WithSQL(builtintest.Runtime().SQL())).Parse()
	if err != nil {
		return nil, err
	}
	table, ok := statements.Statements[0].(*ast.CreateTableNode)
	c.Assert(ok, qt.IsTrue)
	return table.Columns[0].Default, nil
}

// A word a default writes alone is a function call where the dialect's
// descriptor names it, such as CURRENT_USER, in any letter case. It is an
// expression where the engine reads it as a column or a function, as MariaDB
// and ClickHouse do, and the string it spells on SQLite. Numbers, booleans and
// literals are read as before (stokaro/ptah#7652).
func TestParse_BareWordDefault_HappyPath(t *testing.T) {
	rows := []struct {
		name, dialect, column string
		wantExpression        string
		wantValue             string
	}{
		{name: "PostgreSQL, current_user", dialect: "postgres", column: "a text DEFAULT current_user", wantExpression: "current_user"},
		{name: "PostgreSQL, Session_User", dialect: "postgres", column: "a text DEFAULT Session_User", wantExpression: "Session_User"},
		{name: "PostgreSQL, CURRENT_ROLE", dialect: "postgres", column: "a text DEFAULT CURRENT_ROLE", wantExpression: "CURRENT_ROLE"},
		{name: "PostgreSQL, user", dialect: "postgres", column: "a text DEFAULT user", wantExpression: "user"},
		{name: "PostgreSQL, current_schema", dialect: "postgres", column: "a text DEFAULT current_schema", wantExpression: "current_schema"},
		{name: "PostgreSQL, current_catalog", dialect: "postgres", column: "a text DEFAULT current_catalog", wantExpression: "current_catalog"},
		{name: "PostgreSQL, system_user", dialect: "postgres", column: "a text DEFAULT system_user", wantExpression: "system_user"},
		{name: "PostgreSQL, a column clause after the word", dialect: "postgres", column: "a text DEFAULT current_user NOT NULL", wantExpression: "current_user"},
		{name: "PostgreSQL, a number", dialect: "postgres", column: "a int DEFAULT 42", wantValue: "42"},
		{name: "PostgreSQL, a boolean", dialect: "postgres", column: "a boolean DEFAULT TRUE", wantValue: "TRUE"},
		{name: "PostgreSQL, a quoted word", dialect: "postgres", column: "a text DEFAULT 'current_user'", wantValue: "'current_user'"},
		{name: "PostgreSQL, an escape string", dialect: "postgres", column: "a text DEFAULT E'x'", wantValue: "'x'"},
		{name: "PostgreSQL, a word and an operator", dialect: "postgres", column: "a int DEFAULT b + 1", wantExpression: "b + 1"},
		{name: "CockroachDB, current_role", dialect: "cockroachdb", column: "a text DEFAULT current_role", wantExpression: "current_role"},
		{name: "YugabyteDB, current_catalog", dialect: "yugabytedb", column: "a text DEFAULT current_catalog", wantExpression: "current_catalog"},
		{name: "SQL Server, CURRENT_USER", dialect: "sqlserver", column: "a nvarchar(10) DEFAULT CURRENT_USER", wantExpression: "CURRENT_USER"},
		{name: "SQL Server, system_user", dialect: "sqlserver", column: "a nvarchar(10) DEFAULT system_user", wantExpression: "system_user"},
		{name: "SQL Server, CURRENT_DATE", dialect: "sqlserver", column: "a date DEFAULT CURRENT_DATE", wantExpression: "CURRENT_DATE"},
		{name: "SQL Server, a boolean", dialect: "sqlserver", column: "a bit DEFAULT true", wantValue: "true"},
		{name: "MySQL, LOCALTIME", dialect: "mysql", column: "a datetime DEFAULT LOCALTIME", wantExpression: "LOCALTIME"},
		{name: "MySQL, localtimestamp", dialect: "mysql", column: "a datetime DEFAULT localtimestamp", wantExpression: "localtimestamp"},
		{name: "MariaDB, a column", dialect: "mariadb", column: "a int DEFAULT b", wantExpression: "b"},
		{name: "MariaDB, current_user", dialect: "mariadb", column: "a text DEFAULT current_user", wantExpression: "current_user"},
		{name: "ClickHouse, currentUser", dialect: "clickhouse", column: "a String DEFAULT currentUser", wantExpression: "currentUser"},
		{name: "ClickHouse, a boolean", dialect: "clickhouse", column: "a Bool DEFAULT false", wantValue: "false"},
		{name: "SQLite, a word is a string", dialect: "sqlite", column: "a text DEFAULT abc", wantValue: "abc"},
		{name: "SQLite, current_user is a string", dialect: "sqlite", column: "a text DEFAULT current_user", wantValue: "current_user"},
		{name: "no dialect, current_user", dialect: "", column: "a text DEFAULT current_user", wantExpression: "current_user"},
		{name: "no dialect, another word", dialect: "", column: "a text DEFAULT abc", wantValue: "abc"},
		{name: "a provider engine, current_schema", dialect: "duckdb", column: "a text DEFAULT current_schema", wantExpression: "current_schema"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := parseBareWordDefault(c, row.dialect, "CREATE TABLE t ("+row.column+", z int);")

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.IsNotNil)
			c.Assert(got.Expression, qt.Equals, row.wantExpression)
			c.Assert(got.Value, qt.Equals, row.wantValue)
		})
	}
}

// ALTER TABLE reads a default the same way CREATE TABLE does, in ADD COLUMN
// and in SET DEFAULT.
func TestParse_BareWordDefault_AlterTable_HappyPath(t *testing.T) {
	c := qt.New(t)

	statements, err := parser.NewParser("ALTER TABLE t ADD COLUMN a text DEFAULT current_user; "+
		"ALTER TABLE t ALTER COLUMN b SET DEFAULT session_user;",
		parser.WithDialect("postgres"), parser.WithSQL(builtintest.Runtime().SQL())).Parse()

	c.Assert(err, qt.IsNil)
	added, ok := statements.Statements[0].(*ast.AlterTableNode)
	c.Assert(ok, qt.IsTrue)
	addColumn, ok := added.Operations[0].(*ast.AddColumnOperation)
	c.Assert(ok, qt.IsTrue)
	c.Assert(addColumn.Column.Default.Expression, qt.Equals, "current_user")
	changed, ok := statements.Statements[1].(*ast.AlterTableNode)
	c.Assert(ok, qt.IsTrue)
	alter, ok := changed.Operations[0].(*ast.AlterColumnOperation)
	c.Assert(ok, qt.IsTrue)
	c.Assert(alter.Default.Expression, qt.Equals, "session_user")
}

// A word the engine does not read as a default is refused at the word, with
// the quoted string to write instead. Read as a value, `DEFAULT nonsense` was
// applied as 'nonsense', which PostgreSQL itself refuses (stokaro/ptah#7652).
func TestParse_BareWordDefault_FailurePath(t *testing.T) {
	const postgres = `PostgreSQL reads it as a column reference and answers cannot use column reference in DEFAULT expression`
	rows := []struct {
		name, dialect, sql, wantErr string
	}{
		{
			name: "PostgreSQL, a word", dialect: "postgres", sql: "CREATE TABLE t (a text DEFAULT nonsense);",
			wantErr: `line 1, column 32: expected default value: DEFAULT nonsense is a bare word, not a string: ` +
				`write DEFAULT 'nonsense' for the string; ` + postgres,
		},
		{
			name: "PostgreSQL, off before a column clause", dialect: "postgres", sql: "CREATE TABLE t (a text DEFAULT off NOT NULL);",
			wantErr: `line 1, column 32: expected default value: DEFAULT off is a bare word, not a string: ` +
				`write DEFAULT 'off' for the string; ` + postgres,
		},
		{
			name: "PostgreSQL, a qualified name", dialect: "postgres", sql: "CREATE TABLE t (a text DEFAULT public.abc);",
			wantErr: `line 1, column 32: expected default value: DEFAULT public.abc is a bare word, not a string: ` +
				`write DEFAULT 'public.abc' for the string; ` + postgres,
		},
		{
			name: "PostgreSQL, ADD COLUMN", dialect: "postgres", sql: "ALTER TABLE t ADD COLUMN a text DEFAULT nonsense;",
			wantErr: `line 1, column 41: expected default value: DEFAULT nonsense is a bare word, .*`,
		},
		{
			name: "PostgreSQL, SET DEFAULT", dialect: "postgres", sql: "ALTER TABLE t ALTER COLUMN a SET DEFAULT nonsense;",
			wantErr: `line 1, column 42: expected default value after ALTER COLUMN a SET DEFAULT: DEFAULT nonsense is a bare word, .*`,
		},
		{
			name: "CockroachDB, system_user", dialect: "cockroachdb", sql: "CREATE TABLE t (a text DEFAULT system_user);",
			wantErr: `.*DEFAULT system_user is a bare word, .*; CockroachDB v26.4.3 reads it as a column reference .*`,
		},
		{
			name: "YugabyteDB, system_user", dialect: "yugabytedb", sql: "CREATE TABLE t (a text DEFAULT system_user);",
			wantErr: `.*DEFAULT system_user is a bare word, .*; YugabyteDB reads it as a column reference .*`,
		},
		{
			name: "SQL Server, current_role", dialect: "sqlserver", sql: "CREATE TABLE t (a nvarchar(10) DEFAULT current_role);",
			wantErr: `.*DEFAULT current_role is a bare word, .*; SQL Server 2025 answers Msg 128, The name is not permitted in this context, to it`,
		},
		{
			name: "MySQL, current_user", dialect: "mysql", sql: "CREATE TABLE t (a varchar(10) DEFAULT current_user);",
			wantErr: `.*DEFAULT current_user is a bare word, .*; MySQL 8.4 answers ERROR 1064 \(42000\) to it; .*`,
		},
		{
			name: "Oracle, DEFAULT ON NULL", dialect: "oracle", sql: "CREATE TABLE t (a number DEFAULT ON NULL s.NEXTVAL);",
			wantErr: `line 1, column 34: expected default value: unsupported feature: DEFAULT ON NULL`,
		},
		{
			name: "Oracle, a word", dialect: "oracle", sql: "CREATE TABLE t (a varchar2(10) DEFAULT nonsense);",
			wantErr: `.*DEFAULT nonsense is a bare word, .*; Oracle Free 23.26 reads it as a column name and answers ORA-00904 or ORA-00984`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(row.sql, parser.WithDialect(row.dialect),
				parser.WithSQL(builtintest.Runtime().SQL())).Parse()

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// A quoted name a default writes alone is the string it names on SQLite and a
// column on MariaDB and ClickHouse. Where the dialect reads a double-quoted
// token as a string, as MySQL does, it stays one. Kept as a value,
// `DEFAULT ""` was written to SQLite as a string of two quotes
// (stokaro/ptah#7733).
func TestParse_QuotedNameDefault_HappyPath(t *testing.T) {
	rows := []struct {
		name, dialect, column string
		wantExpression        string
		wantValue             string
	}{
		{name: "SQLite, empty double quotes", dialect: "sqlite", column: `a text DEFAULT ""`, wantValue: "''"},
		{name: "SQLite, a double-quoted word", dialect: "sqlite", column: `a text DEFAULT "new" NOT NULL`, wantValue: "'new'"},
		{name: "SQLite, a doubled quote", dialect: "sqlite", column: `a text DEFAULT "a""b"`, wantValue: `'a"b'`},
		{name: "SQLite, backticks", dialect: "sqlite", column: "a text DEFAULT `it's`", wantValue: "'it''s'"},
		{name: "SQLite, brackets", dialect: "sqlite", column: "a text DEFAULT [a b]", wantValue: "'a b'"},
		{name: "SQLite, a single-quoted string of quotes", dialect: "sqlite", column: `a text DEFAULT '""'`, wantValue: `'""'`},
		{name: "MySQL, double quotes are a string", dialect: "mysql", column: `a varchar(10) DEFAULT "new"`, wantValue: "'new'"},
		{name: "MariaDB, a backticked column", dialect: "mariadb", column: "a int DEFAULT `b`", wantExpression: "`b`"},
		{name: "ClickHouse, a double-quoted column", dialect: "clickhouse", column: `a String DEFAULT "b"`, wantExpression: `"b"`},
		{name: "ClickHouse, a backticked column", dialect: "clickhouse", column: "a String DEFAULT `b`", wantExpression: "`b`"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := parseBareWordDefault(c, row.dialect, "CREATE TABLE t ("+row.column+", z int);")

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.IsNotNil)
			c.Assert(got.Expression, qt.Equals, row.wantExpression)
			c.Assert(got.Value, qt.Equals, row.wantValue)
		})
	}
}

// An engine that refuses a bare word refuses the quoted name too: kept as a
// value, it was written as the string with its quotes (stokaro/ptah#7733).
func TestParse_QuotedNameDefault_FailurePath(t *testing.T) {
	rows := []struct{ name, dialect, column, wantErr string }{
		{
			name: "PostgreSQL", dialect: "postgres", column: `a text DEFAULT "x"`,
			wantErr: `line 1, column 32: expected default value: DEFAULT "x" is a quoted name, not a string: ` +
				`write DEFAULT 'x' for the string; PostgreSQL reads it as a column reference .*`,
		},
		{
			name: "PostgreSQL, with a cast", dialect: "postgres", column: `a text DEFAULT "x"::text`,
			wantErr: `.*DEFAULT "x"::text is a quoted name, .*`,
		},
		{name: "CockroachDB", dialect: "cockroachdb", column: `a text DEFAULT "x"`, wantErr: `.*is a quoted name, .*CockroachDB.*`},
		{name: "SQL Server, double quotes", dialect: "sqlserver", column: `a nvarchar(9) DEFAULT "x"`, wantErr: `.*is a quoted name, .*SQL Server.*`},
		{name: "SQL Server, brackets", dialect: "sqlserver", column: `a nvarchar(9) DEFAULT [x]`, wantErr: `.*DEFAULT \[x\] is a quoted name, .*`},
		{name: "Oracle", dialect: "oracle", column: `a varchar2(9) DEFAULT "x"`, wantErr: `.*is a quoted name, .*Oracle.*`},
		{name: "MySQL, backticks", dialect: "mysql", column: "a varchar(9) DEFAULT `x`", wantErr: `.*DEFAULT ` + "`x`" + ` is a quoted name, .*MySQL.*`},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser("CREATE TABLE t ("+row.column+");", parser.WithDialect(row.dialect),
				parser.WithSQL(builtintest.Runtime().SQL())).Parse()

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// On SQL Server a statement also ends at a GO line and where the next one
// begins. A bare word or a quoted name there is refused as before a semicolon:
// read as a value, `DEFAULT abc` was written as the string 'abc'
// (stokaro/ptah#7652, stokaro/ptah#7675).
func TestParse_BareWordDefault_EndOfSQLServerStatement_FailurePath(t *testing.T) {
	rows := []struct{ name, sql, wantErr string }{
		{
			name: "a word before GO", sql: "ALTER TABLE t ADD c int DEFAULT abc\nGO\n",
			wantErr: `.*DEFAULT abc is a bare word, not a string: .*`,
		},
		{
			name: "a word before the next statement", sql: "ALTER TABLE t ADD c int DEFAULT abc\nCREATE TABLE u (a int)\nGO\n",
			wantErr: `.*DEFAULT abc is a bare word, not a string: .*`,
		},
		{
			name: "double quotes before GO", sql: "ALTER TABLE t ADD c varchar(10) DEFAULT \"x\"\nGO\n",
			wantErr: `.*DEFAULT "x" is a quoted name, not a string: .*`,
		},
		{
			name: "brackets before the next statement", sql: "ALTER TABLE t ADD c varchar(10) DEFAULT [x]\nDROP TABLE u\n",
			wantErr: `.*DEFAULT \[x\] is a quoted name, not a string: .*`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(row.sql, parser.WithDialect("sqlserver"),
				parser.WithSQL(builtintest.Runtime().SQL())).Parse()

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}
