package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/internal/parser"
)

// The linters and the migration readers read a CREATE TABLE from a query with
// this parser, so it keeps the query rather than refusing it; the schema read
// refuses it.
func TestParse_CreateTableFromQuery_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    string
	}{
		{name: "AS SELECT", dialect: "postgres", sql: "CREATE TABLE d AS SELECT a FROM c;", want: "SELECT a FROM c"},
		{name: "AS a parenthesized query", dialect: "postgres", sql: "CREATE TABLE d AS (SELECT a FROM c);", want: "(SELECT a FROM c)"},
		{name: "AS WITH", dialect: "sqlite", sql: "CREATE TABLE d AS WITH x AS (SELECT 1) SELECT * FROM x;", want: "WITH x AS (SELECT 1) SELECT * FROM x"},
		{name: "MySQL IGNORE stays in the text", dialect: "mysql", sql: "CREATE TABLE d IGNORE AS SELECT 1;", want: "IGNORE AS SELECT 1"},
		{name: "MySQL a parenthesized query without AS", dialect: "mysql", sql: "CREATE TABLE d (SELECT 1);", want: "(SELECT 1)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect(test.dialect)).Parse()

			c.Assert(err, qt.IsNil)
			c.Assert(statements.Statements, qt.HasLen, 1)
			table, ok := statements.Statements[0].(*ast.CreateTableNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(table.SelectBody, qt.Equals, test.want)
			c.Assert(table.Columns, qt.HasLen, 0)
		})
	}
}

// SELECT ... INTO is stepped over and noted with the table it creates.
func TestParse_SelectedInto_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    []parser.SelectInto
	}{
		{name: "a table", dialect: "postgres", sql: "SELECT a INTO d FROM c;", want: []parser.SelectInto{{Table: "d", Start: 9}}},
		{name: "a temporary table", dialect: "postgres", sql: "SELECT a INTO TEMP d FROM c;", want: []parser.SelectInto{{Table: "d", Temporary: true, Start: 9}}},
		{name: "a name with an empty part", dialect: "sqlserver", sql: "SELECT a INTO tempdb..d FROM c;", want: []parser.SelectInto{{Table: "tempdb..d", Start: 9}}},
		{name: "two statements", dialect: "postgres", sql: "SELECT a INTO d FROM c; SELECT a INTO e FROM c;", want: []parser.SelectInto{{Table: "d", Start: 9}, {Table: "e", Start: 33}}},
		{name: "a variable", dialect: "mysql", sql: "SELECT a INTO @v FROM c;"},
		{name: "an INSERT", dialect: "postgres", sql: "INSERT INTO d SELECT a FROM c;"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			read := parser.NewParser(test.sql, parser.WithDialect(test.dialect))

			statements, err := read.Parse()

			c.Assert(err, qt.IsNil)
			c.Assert(statements.Statements, qt.HasLen, 0)
			c.Assert(read.SelectedInto(), qt.DeepEquals, test.want)
		})
	}
}
