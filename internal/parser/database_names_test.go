package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/parser"
)

// tableNames is the name of each table statements create, as the parser
// returns it.
func tableNames(statements *ast.StatementList) []string {
	var names []string
	for _, statement := range statements.Statements {
		if table, ok := statement.(*ast.CreateTableNode); ok {
			names = append(names, table.Name)
		}
	}
	return names
}

// TestParse_DatabaseNames_HappyPath reads T-SQL names that carry a database.
// A database part that names the database a leading USE selected is the
// file's own and is dropped, with an empty schema part after it, comparing
// the names without case as SQL Server's default collation does. A name in
// tempdb is kept whole for the schema read to refuse as temporary. Measured
// on SQL Server 2025: `CREATE TABLE tempdb..t3 (a int)` creates t3 in tempdb
// in the default schema.
func TestParse_DatabaseNames_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "the database a USE selected, with a schema",
			sql:  "USE app;\nCREATE TABLE app.dbo.t (a int);",
			want: []string{"dbo.t"},
		},
		{
			name: "the database a USE selected, bracketed and in another case, with an empty schema",
			sql:  "USE app;\nCREATE TABLE [APP]..t (a int);",
			want: []string{"t"},
		},
		{
			name: "tempdb with a schema is kept whole",
			sql:  "CREATE TABLE tempdb.dbo.t4 (a int);",
			want: []string{"tempdb.dbo.t4"},
		},
		{
			name: "tempdb with an empty schema is kept whole",
			sql:  "CREATE TABLE tempdb..t3 (a int);",
			want: []string{"tempdb..t3"},
		},
		{
			name: "a name of two parts is kept",
			sql:  "CREATE TABLE dbo.t (a int);",
			want: []string{"dbo.t"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect("sqlserver")).Parse()

			c.Assert(err, qt.IsNil)
			c.Assert(tableNames(statements), qt.DeepEquals, test.want)
		})
	}
}

// TestParse_DatabaseNames_FailurePath refuses a database part that names
// another database than the file's, and a fourth part that names a linked
// server: a schema file declares the objects of one database. Measured on SQL
// Server 2025: `CREATE TABLE otherdb.dbo.t5 (a int)` creates t5 in otherdb.
// Without the refusal it is read as a table of the file's database in a schema
// named otherdb.dbo. Where no name carries a database, an empty part between
// two dots is no name, as PostgreSQL reads it.
func TestParse_DatabaseNames_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name: "another database", dialect: "sqlserver",
			sql:     "CREATE TABLE otherdb.dbo.t5 (a int);",
			wantErr: `line 1, column 14: unsupported feature: otherdb.dbo.t5 names database otherdb, and a schema file declares the objects of the one database it is applied to; write the name without the database`,
		},
		{
			name: "another database than the one a USE selected", dialect: "sqlserver",
			sql:     "USE app;\nCREATE TABLE other..t (a int);",
			wantErr: `line 2, column 14: unsupported feature: other..t names database other, and a schema file declares the objects of the one database it is applied to; write the name without the database`,
		},
		{
			name: "a table an index is on, in another database", dialect: "sqlserver",
			sql:     "CREATE TABLE t (a int);\nCREATE INDEX i ON otherdb.dbo.t (a);",
			wantErr: `line 2, column 19: unsupported feature: otherdb.dbo.t names database otherdb, and a schema file declares the objects of the one database it is applied to; write the name without the database`,
		},
		{
			name: "a linked server", dialect: "sqlserver",
			sql:     "CREATE TABLE srv.app.dbo.t (a int);",
			wantErr: `line 1, column 14: unsupported feature: srv.app.dbo.t names an object on the linked server srv, and a schema file declares the objects of one database; write the name without the server and the database`,
		},
		{
			name: "PostgreSQL, an empty part", dialect: "postgres",
			sql:     "CREATE TABLE app..t (a int);",
			wantErr: `line 1, column 18: expected identifier after '.' in table name: expected identifier, got Operator`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect(test.dialect)).Parse()

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// TestParse_DatabaseNames_SentinelFailurePath pins that a name in another
// database is refused as a feature the reader lacks, so a caller can tell it
// from a syntax error.
func TestParse_DatabaseNames_SentinelFailurePath(t *testing.T) {
	c := qt.New(t)

	statements, err := parser.NewParser("CREATE TABLE otherdb.dbo.t5 (a int);", parser.WithDialect("sqlserver")).Parse()

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(statements, qt.IsNil)
}
