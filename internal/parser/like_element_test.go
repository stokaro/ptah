package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/parser"
)

// An unquoted LIKE where a column name is read copies another table's columns,
// or is a syntax error, on a server that reserves the word. Read as a column
// called like, a table whose columns it copies is one column wide, and schema
// apply drops every other column (stokaro/ptah#7650).
func TestParseReservedLike_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantAt  string
	}{
		{name: "PostgreSQL element", dialect: platform.Postgres, sql: "CREATE TABLE a (LIKE b);", wantAt: "17"},
		{name: "PostgreSQL after a column", dialect: platform.Postgres, sql: "CREATE TABLE a (x int, LIKE b);", wantAt: "24"},
		{name: "PostgreSQL with options", dialect: platform.Postgres, sql: "CREATE TABLE a (LIKE b INCLUDING ALL);", wantAt: "17"},
		{name: "PostgreSQL qualified source", dialect: platform.Postgres, sql: "CREATE TABLE a (like public.b);", wantAt: "17"},
		{name: "PostgreSQL quoted source", dialect: platform.Postgres, sql: `CREATE TABLE a (LIKE "b");`, wantAt: "17"},
		{name: "PostgreSQL bare form", dialect: platform.Postgres, sql: "CREATE TABLE a LIKE b;", wantAt: "16"},
		{name: "PostgreSQL ADD", dialect: platform.Postgres, sql: "ALTER TABLE a ADD like int;", wantAt: "19"},
		{name: "PostgreSQL ADD COLUMN", dialect: platform.Postgres, sql: "ALTER TABLE a ADD COLUMN LIKE int;", wantAt: "26"},
		{name: "CockroachDB", dialect: platform.CockroachDB, sql: "CREATE TABLE a (LIKE b);", wantAt: "17"},
		{name: "YugabyteDB", dialect: platform.YugabyteDB, sql: "CREATE TABLE a (LIKE b);", wantAt: "17"},
		{name: "MySQL", dialect: platform.MySQL, sql: "CREATE TABLE a (LIKE b);", wantAt: "17"},
		{name: "MySQL bare form", dialect: platform.MySQL, sql: "CREATE TABLE a LIKE b;", wantAt: "16"},
		{name: "MySQL MODIFY", dialect: platform.MySQL, sql: "ALTER TABLE a MODIFY like int;", wantAt: "22"},
		{name: "MariaDB", dialect: platform.MariaDB, sql: "CREATE TABLE a (LIKE b);", wantAt: "17"},
		{name: "SQL Server", dialect: platform.SQLServer, sql: "CREATE TABLE a (LIKE b);", wantAt: "17"},
		{name: "Oracle", dialect: platform.Oracle, sql: "CREATE TABLE a (LIKE b);", wantAt: "17"},
		{name: "Oracle ADD list", dialect: platform.Oracle, sql: "ALTER TABLE a ADD (x int, LIKE b);", wantAt: "27"},
		{name: "no dialect", sql: "CREATE TABLE a (LIKE b);", wantAt: "17"},
		{name: "a provider's engine", dialect: "ydb-like", sql: "CREATE TABLE a (LIKE b);", wantAt: "17"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect(test.dialect)).Parse()

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `line 1, column `+test.wantAt+`: unsupported feature: LIKE, which copies `+
				`the columns of another table: write the columns out, or quote the name of a column called like`)
			c.Assert(statements, qt.IsNil)
		})
	}
}

func TestParseReservedLike_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    []string
	}{
		{name: "PostgreSQL quoted name", dialect: platform.Postgres, sql: `CREATE TABLE a ("like" int);`, want: []string{`"like" int`}},
		{name: "MySQL quoted name", dialect: platform.MySQL, sql: "CREATE TABLE a (`like` int);", want: []string{"`like` int"}},
		{name: "SQL Server quoted name", dialect: platform.SQLServer, sql: "CREATE TABLE a ([like] int);", want: []string{"[like] int"}},
		{name: "a name that starts with like", dialect: platform.Postgres, sql: "CREATE TABLE a (likes int);", want: []string{"likes int"}},
		{name: "SQLite element", dialect: platform.SQLite, sql: "CREATE TABLE a (LIKE b);", want: []string{"LIKE b"}},
		{name: "ClickHouse element", dialect: platform.ClickHouse, sql: "CREATE TABLE a (like String);", want: []string{"like String"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect(test.dialect)).Parse()
			c.Assert(err, qt.IsNil)
			table, ok := statements.Statements[0].(*ast.CreateTableNode)
			c.Assert(ok, qt.IsTrue)
			var columns []string
			for _, column := range table.Columns {
				columns = append(columns, column.Name+" "+column.Type)
			}

			c.Assert(columns, qt.DeepEquals, test.want)
		})
	}
}
