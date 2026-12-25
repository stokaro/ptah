package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
)

// A table created from a query has the columns the query returns, which no
// reader of the file knows. Skipped or read with no columns, the table is
// planned away, or its columns are, from a database the same file built
// (stokaro/ptah#8241).
func TestRead_QueryTable_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{name: "PostgreSQL SELECT INTO", dialect: "postgres", sql: "SELECT a INTO d FROM c;",
			wantErr: `line 2, column 10: .*SELECT \.\.\. INTO d takes the columns of d from a query.*`},
		{name: "SELECT INTO after a common table expression", dialect: "postgres", sql: "WITH x AS (SELECT a FROM c) SELECT a INTO d FROM x;",
			wantErr: `line 2, column 38: .*SELECT \.\.\. INTO d .*`},
		{name: "SELECT INTO UNLOGGED TABLE", dialect: "postgres", sql: "SELECT a INTO UNLOGGED TABLE d FROM c;",
			wantErr: `.*SELECT \.\.\. INTO d .*`},
		{name: "SELECT INTO a quoted name in a schema", dialect: "postgres", sql: `SELECT a INTO public."D" FROM c;`,
			wantErr: `.*SELECT \.\.\. INTO public\."D" .*`},
		{name: "the first SELECT of a UNION", dialect: "postgres", sql: "SELECT a INTO d FROM c UNION SELECT a FROM c;",
			wantErr: `.*SELECT \.\.\. INTO d .*`},
		{name: "a select list with FROM in it", dialect: "postgres", sql: "SELECT a IS DISTINCT FROM 1 INTO d FROM c;",
			wantErr: `.*SELECT \.\.\. INTO d .*`},
		{name: "columns and a function named as statements are", dialect: "postgres", sql: "SELECT delete, replace(a, 'x', 'y') INTO d FROM c;",
			wantErr: `.*SELECT \.\.\. INTO d .*`},
		{name: "a bare alias named update", dialect: "postgres", sql: "SELECT a update INTO d FROM c;",
			wantErr: `.*SELECT \.\.\. INTO d .*`},
		{name: "a column named delete after an operator", dialect: "postgres", sql: "SELECT a + delete INTO d FROM c;",
			wantErr: `.*SELECT \.\.\. INTO d .*`},
		{name: "a column named merge in a CASE", dialect: "sqlite", sql: "SELECT CASE WHEN merge THEN 1 END INTO d FROM c;",
			wantErr: `.*SELECT \.\.\. INTO d .*`},
		{name: "YugabyteDB SELECT INTO", dialect: "yugabytedb", sql: "SELECT a INTO d FROM c;",
			wantErr: `.*SELECT \.\.\. INTO d .*`},
		{name: "SELECT INTO with no target dialect", dialect: "", sql: "SELECT a INTO d FROM c;",
			wantErr: `.*SELECT \.\.\. INTO d .*`},
		{name: "SQL Server SELECT INTO a bracketed name", dialect: "sqlserver", sql: "SELECT a INTO [dbo].[d] FROM c;",
			wantErr: `.*SELECT \.\.\. INTO \[dbo\]\.\[d\] .*`},
		{name: "SQL Server SELECT INTO after SET with no semicolon", dialect: "sqlserver", sql: "SET NOCOUNT ON\nSELECT a INTO d FROM c\nGO",
			wantErr: `line 3, column 10: .*SELECT \.\.\. INTO d .*`},
		{name: "SQL Server SELECT INTO after a table with no semicolon", dialect: "sqlserver", sql: "CREATE TABLE u (a int)\nSELECT a INTO d FROM u\nGO",
			wantErr: `line 3, column 10: .*SELECT \.\.\. INTO d .*`},
		{name: "PostgreSQL CREATE TABLE AS", dialect: "postgres", sql: "CREATE TABLE d AS SELECT a FROM c;",
			wantErr: `line 2, column 1: .*CREATE TABLE d takes the columns of d from a query.*`},
		{name: "CREATE TABLE AS with a column list", dialect: "oracle", sql: "CREATE TABLE d (x) AS SELECT a FROM c;",
			wantErr: `.*CREATE TABLE d takes .*`},
		{name: "a parenthesized query after AS", dialect: "postgres", sql: "CREATE TABLE d AS (SELECT a FROM c);",
			wantErr: `.*CREATE TABLE d takes .*`},
		{name: "WITH after AS", dialect: "sqlite", sql: "CREATE TABLE d AS WITH x AS (SELECT 1) SELECT * FROM x;",
			wantErr: `.*CREATE TABLE d takes .*`},
		{name: "TABLE after AS", dialect: "postgres", sql: "CREATE TABLE d AS TABLE c;",
			wantErr: `.*CREATE TABLE d takes .*`},
		{name: "VALUES after AS", dialect: "postgres", sql: "CREATE TABLE d AS VALUES (1);",
			wantErr: `.*CREATE TABLE d takes .*`},
		{name: "SQLite CREATE TABLE AS", dialect: "sqlite", sql: "CREATE TABLE d AS SELECT a FROM c;",
			wantErr: `.*CREATE TABLE d takes .*`},
		{name: "ClickHouse AS SELECT after the engine", dialect: "clickhouse", sql: "CREATE TABLE d ENGINE = Memory AS SELECT a FROM c;",
			wantErr: `.*CREATE TABLE d takes .*`},
		{name: "SQL Server CREATE TABLE AS", dialect: "sqlserver", sql: "CREATE TABLE d AS SELECT a FROM c;",
			wantErr: `.*CREATE TABLE d takes .*`},
		{name: "MySQL without AS", dialect: "mysql", sql: "CREATE TABLE d SELECT a FROM c;",
			wantErr: `.*CREATE TABLE d takes .*`},
		{name: "MySQL columns beside the query's", dialect: "mysql", sql: "CREATE TABLE d (id int) SELECT a FROM c;",
			wantErr: `.*CREATE TABLE d takes .*`},
		{name: "MySQL IGNORE before the query", dialect: "mysql", sql: "CREATE TABLE d (id int) IGNORE AS SELECT 1;",
			wantErr: `.*CREATE TABLE d takes .*`},
		{name: "MySQL TABLE without AS", dialect: "mysql", sql: "CREATE TABLE d TABLE c;",
			wantErr: `.*CREATE TABLE d takes .*`},
		{name: "MySQL a parenthesized query after the columns", dialect: "mysql", sql: "CREATE TABLE d (id int) (SELECT a FROM c);",
			wantErr: `.*CREATE TABLE d takes .*`},
		{name: "MySQL a parenthesized query, not a column named SELECT", dialect: "mysql", sql: "CREATE TABLE d (SELECT 1);",
			wantErr: `.*CREATE TABLE d takes .*`},
		{name: "MariaDB a union in parentheses", dialect: "mariadb", sql: "CREATE TABLE d ((SELECT 1) UNION (SELECT 2));",
			wantErr: `.*CREATE TABLE d takes .*`},
		{name: "MySQL VALUES in parentheses", dialect: "mysql", sql: "CREATE TABLE d (VALUES ROW(1));",
			wantErr: `.*CREATE TABLE d takes .*`},
		{name: "MySQL WITH in parentheses", dialect: "mysql", sql: "CREATE TABLE d (WITH x AS (SELECT a FROM c) SELECT * FROM x);",
			wantErr: `.*CREATE TABLE d takes .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, statements, err := readWithOwners([]byte("CREATE TABLE c (a int);\n"+test.sql), test.dialect)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(statements, qt.IsNil)
			c.Assert(database.Tables, qt.IsNil)
		})
	}
}

// A SELECT that creates no table, one into a temporary table, and a guarded
// CREATE TABLE ... AS the server skips declare nothing, and the file reads as
// before.
func TestRead_SelectCreatingNoSchemaTable_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
	}{
		{name: "MySQL into a variable", dialect: "mysql", sql: "SELECT a INTO @v FROM c;"},
		{name: "MySQL into a variable after FROM", dialect: "mysql", sql: "SELECT a FROM c INTO @v;"},
		{name: "MySQL into a file", dialect: "mysql", sql: "SELECT a INTO OUTFILE '/tmp/x' FROM c;"},
		{name: "MariaDB into a routine variable", dialect: "mariadb", sql: "SELECT a INTO v FROM c;"},
		{name: "ClickHouse into a file", dialect: "clickhouse", sql: "SELECT a FROM c INTO OUTFILE 'x';"},
		{name: "PostgreSQL into TEMP", dialect: "postgres", sql: "SELECT a INTO TEMP d FROM c;"},
		{name: "PostgreSQL into LOCAL TEMPORARY TABLE", dialect: "postgres", sql: "SELECT a INTO LOCAL TEMPORARY TABLE d FROM c;"},
		{name: "PostgreSQL into the temporary schema", dialect: "postgres", sql: "SELECT a INTO pg_temp.d FROM c;"},
		{name: "SQL Server into #d", dialect: "sqlserver", sql: "SELECT a INTO #d FROM c;"},
		{name: "SQL Server into dbo.#d", dialect: "sqlserver", sql: "SELECT a INTO dbo.#d FROM c;"},
		{name: "SQL Server into tempdb", dialect: "sqlserver", sql: "SELECT a INTO tempdb..d FROM c;"},
		{name: "SQL Server into a variable named into", dialect: "sqlserver", sql: "SELECT @into = a FROM c;"},
		{name: "INSERT INTO ... SELECT", dialect: "postgres", sql: "INSERT INTO c SELECT a FROM c;"},
		{name: "INSERT INTO after a common table expression", dialect: "postgres", sql: "WITH x AS (SELECT a FROM c) INSERT INTO c SELECT a FROM x;"},
		{name: "MERGE INTO", dialect: "postgres", sql: "MERGE INTO c USING c AS s ON true WHEN NOT MATCHED THEN INSERT VALUES (1);"},
		{name: "OUTPUT INTO", dialect: "sqlserver", sql: "INSERT INTO c OUTPUT inserted.a INTO audit SELECT a FROM c;"},
		{name: "OUTPUT INTO after a SELECT with no semicolon", dialect: "sqlserver", sql: "SELECT 1\nDELETE FROM c OUTPUT deleted.a INTO audit\nGO"},
		{name: "a guarded CREATE TABLE AS of a declared table", dialect: "postgres", sql: "CREATE TABLE IF NOT EXISTS c AS SELECT 1;"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := readWithOwners([]byte("CREATE TABLE c (a int);\n"+test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Tables, qt.HasLen, 1)
			c.Assert(database.Tables[0].Name, qt.Equals, "c")
			c.Assert(database.Fields, qt.HasLen, 1)
		})
	}
}

// A column whose name opens a query elsewhere is still a column where the
// engine takes it: ClickHouse keeps a column named select, and PostgreSQL one
// named values.
func TestRead_ColumnNamedLikeAQuery_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    string
	}{
		{name: "ClickHouse select", dialect: "clickhouse", sql: "CREATE TABLE d (select Int32) ENGINE = Memory;", want: "select"},
		{name: "PostgreSQL values", dialect: "postgres", sql: "CREATE TABLE d (values int);", want: "values"},
		{name: "MySQL quoted", dialect: "mysql", sql: "CREATE TABLE d (`select` int);", want: "select"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := readWithOwners([]byte(test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Fields, qt.HasLen, 1)
			c.Assert(database.Fields[0].Name, qt.Equals, test.want)
		})
	}
}
