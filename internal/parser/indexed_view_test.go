package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/internal/parser"
)

// parsedSQLServerStatement parses sql as one SQL Server statement and returns
// its node.
func parsedSQLServerStatement(c *qt.C, sql string) ast.Node {
	c.Helper()
	statements, err := parser.NewParser(sql, parser.WithDialect(platform.SQLServer)).Parse()
	c.Assert(err, qt.IsNil)
	c.Assert(statements.Statements, qt.HasLen, 1)
	return statements.Statements[0]
}

// TestParser_ViewAttributes_HappyPath reads the words of T-SQL's WITH clause
// before a view's AS into the view's attributes, upper case and in the order
// written, as sys.sql_modules keeps them.
func TestParser_ViewAttributes_HappyPath(t *testing.T) {
	rows := []struct {
		name string
		sql  string
		want []string
	}{
		{name: "one word", sql: "CREATE VIEW dbo.v WITH SCHEMABINDING AS SELECT a FROM dbo.t;", want: []string{"SCHEMABINDING"}},
		{
			name: "two words in the order written",
			sql:  "CREATE VIEW dbo.v WITH view_metadata, SchemaBinding AS SELECT a FROM dbo.t;",
			want: []string{"VIEW_METADATA", "SCHEMABINDING"},
		},
		{name: "no clause", sql: "CREATE VIEW dbo.v AS SELECT a FROM dbo.t;", want: nil},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			view, ok := parsedSQLServerStatement(c, row.sql).(*ast.CreateViewNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(view.Attributes, qt.DeepEquals, row.want)
			c.Assert(view.Name, qt.Equals, "dbo.v")
		})
	}
}

// TestParser_ViewAttributes_FailurePath refuses a word the dialect's grammar
// does not list for the clause. ENCRYPTION hides the body every read compares,
// and a target that lists no word refuses the clause, as its server does.
func TestParser_ViewAttributes_FailurePath(t *testing.T) {
	rows := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name:    "encryption on SQL Server",
			dialect: platform.SQLServer,
			sql:     "CREATE VIEW dbo.v WITH ENCRYPTION AS SELECT a FROM dbo.t;",
			wantErr: `.*unsupported CREATE VIEW clause: WITH ENCRYPTION`,
		},
		{
			name:    "an unlisted second word",
			dialect: platform.SQLServer,
			sql:     "CREATE VIEW dbo.v WITH SCHEMABINDING, ENCRYPTION AS SELECT a FROM dbo.t;",
			wantErr: `.*unsupported CREATE VIEW clause: WITH ENCRYPTION`,
		},
		{
			name:    "a target that lists no word",
			dialect: platform.Postgres,
			sql:     "CREATE VIEW v WITH SCHEMABINDING AS SELECT a FROM t;",
			wantErr: `.*unsupported CREATE VIEW clause: WITH SCHEMABINDING`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := parser.NewParser(row.sql, parser.WithDialect(row.dialect)).Parse()
			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(got, qt.IsNil)
		})
	}
}

// TestParser_ClusteredIndex_HappyPath reads T-SQL's CLUSTERED before INDEX as
// the index type CLUSTERED, which the SQL Server renderer writes back, with
// UNIQUE ahead of it or without. NONCLUSTERED, the kind a plain CREATE INDEX
// makes, carries no type.
func TestParser_ClusteredIndex_HappyPath(t *testing.T) {
	rows := []struct {
		name       string
		sql        string
		wantType   string
		wantUnique bool
	}{
		{name: "unique clustered", sql: "CREATE UNIQUE CLUSTERED INDEX i ON dbo.v (a);", wantType: "CLUSTERED", wantUnique: true},
		{name: "clustered", sql: "CREATE CLUSTERED INDEX i ON dbo.t (a);", wantType: "CLUSTERED"},
		{name: "nonclustered", sql: "CREATE NONCLUSTERED INDEX i ON dbo.v (a);"},
		{name: "unique nonclustered", sql: "CREATE UNIQUE NONCLUSTERED INDEX i ON dbo.v (a);", wantUnique: true},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			index, ok := parsedSQLServerStatement(c, row.sql).(*ast.IndexNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(index.Type, qt.Equals, row.wantType)
			c.Assert(index.Unique, qt.Equals, row.wantUnique)
			c.Assert(index.Columns, qt.DeepEquals, []string{"a"})
		})
	}
}
