package parser_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/internal/parser"
)

// moduleSummaries reads sql as SQL Server and returns each statement as its
// kind and, for a procedure or a trigger, its body.
func moduleSummaries(c *qt.C, sql string) []string {
	c.Helper()
	statements, err := parser.NewParser(sql, parser.WithDialect(platform.SQLServer)).Parse()
	c.Assert(err, qt.IsNil)
	got := make([]string, 0, len(statements.Statements))
	for _, statement := range statements.Statements {
		got = append(got, moduleSummary(statement))
	}
	return got
}

func moduleSummary(statement ast.Node) string {
	switch node := statement.(type) {
	case *ast.RoutineNode:
		return "procedure: " + node.Body.SQL
	case *ast.CreateTriggerNode:
		return "trigger: " + node.Body
	case *ast.CreateTableNode:
		return "table " + node.Name
	default:
		return fmt.Sprintf("%T", statement)
	}
}

// A body SQL Server stores whole is read whole: the statements after the first
// block of a body that starts with something else, after a block with an ELSE
// or a CATCH, and after a block that a GO line or the end of the input
// follows, are part of it.
func TestParseModuleBody_TransactSQL_ReadsTheWholeBody(t *testing.T) {
	bodies := []struct {
		name string
		body string
	}{
		{name: "SET before a block", body: "SET NOCOUNT ON;\nIF @x IS NULL\nBEGIN\n  SET @x = 0;\nEND\nDELETE FROM t WHERE id = @x;\nINSERT INTO t (id) VALUES (@x)"},
		{name: "IF before a statement", body: "IF @@ROWCOUNT = 0\nBEGIN\n  RETURN;\nEND\nUPDATE t SET n = 1"},
		{name: "WHILE", body: "WHILE @x > 0\nBEGIN\n  SET @x = @x - 1;\nEND\nSELECT @x"},
		{name: "ELSE", body: "IF @x = 1\nBEGIN\n  SELECT 1;\nEND\nELSE\nBEGIN\n  SELECT 2;\nEND"},
		{name: "TRY and CATCH", body: "BEGIN TRY\n  SELECT 1;\nEND TRY\nBEGIN CATCH\n  SELECT 2;\nEND CATCH"},
		{name: "TRY and CATCH before a statement", body: "BEGIN TRY\n  SELECT 1;\nEND TRY\nBEGIN CATCH\n  SELECT 2;\nEND CATCH\nPRINT 'done'"},
		{name: "a block before PRINT", body: "BEGIN\n  SELECT 1;\nEND\nPRINT 'done'"},
		{name: "a block before SELECT", body: "BEGIN\n  SELECT 1;\nEND\nSELECT 2"},
		{name: "a block that names a CASE", body: "BEGIN\n  SELECT CASE WHEN 1 = 1 THEN 1 END;\nEND\nPRINT 'done'"},
		{name: "BEGIN TRAN before a block", body: "BEGIN TRAN;\nIF 1 = 1\nBEGIN\n  SELECT 1;\nEND\nCOMMIT"},
		{name: "a temporary table after a block", body: "IF 1 = 1\nBEGIN\n  SELECT 1;\nEND\nCREATE TABLE #seen (id int)"},
		{name: "a variable named end", body: "BEGIN\n  DECLARE @end date = GETDATE();\n  SELECT @end;\n  SELECT 2;\nEND"},
		{name: "variables named begin and case", body: "BEGIN\n  SET @begin = 1;\n  SET @case = 2;\n  SELECT 2;\nEND"},
	}
	headers := []struct {
		name, head, kind string
	}{
		{name: "procedure", head: "CREATE PROCEDURE p @x int AS\n", kind: "procedure: "},
		{name: "trigger", head: "CREATE TRIGGER trg ON t AFTER UPDATE AS\n", kind: "trigger: "},
	}
	ends := []struct {
		name, after string
		rest        []string
	}{
		{name: "a GO line", after: "\nGO\nCREATE TABLE next (id int);\n", rest: []string{"table next"}},
		{name: "the end of the input", after: "\n", rest: nil},
	}
	for _, test := range bodies {
		for _, header := range headers {
			for _, end := range ends {
				t.Run(test.name+"/"+header.name+"/"+end.name, func(t *testing.T) {
					c := qt.New(t)

					got := moduleSummaries(c, header.head+test.body+end.after)

					c.Assert(got, qt.DeepEquals, append([]string{header.kind + test.body}, end.rest...))
				})
			}
		}
	}
}

// Where a body ends before the batch does: at the END of a body that is one
// block, when the statement after it declares an object and no GO line
// follows, and before a statement that must open its batch.
func TestParseModuleBody_TransactSQL_EndsBeforeTheNextObject(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "a table after a procedure's block",
			sql:  "CREATE PROCEDURE p AS BEGIN SELECT 1; END\nCREATE TABLE next (id int);\n",
			want: []string{"procedure: BEGIN SELECT 1; END", "table next"},
		},
		{
			name: "a table after a trigger's block and its semicolon",
			sql:  "CREATE TRIGGER trg ON t AFTER UPDATE AS BEGIN SELECT 1; END;\nCREATE TABLE next (id int);\n",
			want: []string{"trigger: BEGIN SELECT 1; END", "table next"},
		},
		{
			name: "a table after a TRY and a CATCH",
			sql:  "CREATE PROCEDURE p AS BEGIN TRY SELECT 1; END TRY BEGIN CATCH SELECT 2; END CATCH\nCREATE TABLE next (id int);\n",
			want: []string{"procedure: BEGIN TRY SELECT 1; END TRY BEGIN CATCH SELECT 2; END CATCH", "table next"},
		},
		{
			name: "a table after a block with names that are words",
			sql:  "CREATE PROCEDURE p AS BEGIN SELECT [end], [begin], [case] FROM t; END\nCREATE TABLE next (id int);\n",
			want: []string{"procedure: BEGIN SELECT [end], [begin], [case] FROM t; END", "table next"},
		},
		{
			name: "a procedure after a body with statements after its block",
			sql:  "CREATE PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1; END\nSELECT 2;\nCREATE PROCEDURE q AS SELECT 3;\n",
			want: []string{"procedure: IF 1 = 1 BEGIN SELECT 1; END\nSELECT 2", "procedure: SELECT 3"},
		},
		{
			name: "a trigger after a body with no block",
			sql: "CREATE TRIGGER a ON t AFTER INSERT AS SET NOCOUNT ON;\n" +
				"CREATE OR ALTER TRIGGER b ON t AFTER DELETE AS SET NOCOUNT ON;\n",
			want: []string{"trigger: SET NOCOUNT ON;", "trigger: SET NOCOUNT ON;"},
		},
		{
			name: "a table after a block a declared delimiter ends",
			sql:  "DELIMITER //\nCREATE PROCEDURE p AS BEGIN SELECT 1; END//\nCREATE TABLE next (id int)//\n",
			want: []string{"procedure: BEGIN SELECT 1; END", "table next"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(moduleSummaries(c, test.sql), qt.DeepEquals, test.want)
		})
	}
}

// A declaration after a GO line or a declared delimiter is still part of the
// batch before it, as SQL Server reads it.
func TestParseModuleBody_TransactSQL_KeepsADeclarationOfTheBatch(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "a table after a block, before GO",
			sql:  "CREATE PROCEDURE p AS BEGIN SELECT 1; END\nCREATE TABLE inner_t (id int);\nGO\n",
			want: []string{"procedure: BEGIN SELECT 1; END\nCREATE TABLE inner_t (id int)"},
		},
		{
			name: "a table after an IF block, before GO",
			sql:  "CREATE PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1; END\nCREATE TABLE inner_t (id int);\nGO\n",
			want: []string{"procedure: IF 1 = 1 BEGIN SELECT 1; END\nCREATE TABLE inner_t (id int)"},
		},
		{
			name: "a permission that names CREATE, which starts no statement",
			sql:  "CREATE PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1; END\nDENY SELECT, CREATE VIEW TO guest;\nGO\n",
			want: []string{"procedure: IF 1 = 1 BEGIN SELECT 1; END\nDENY SELECT, CREATE VIEW TO guest"},
		},
		{
			name: "a table in a body with no block",
			sql:  "CREATE PROCEDURE p AS SET NOCOUNT ON;\nCREATE TABLE inner_t (id int);\nGO\n",
			want: []string{"procedure: SET NOCOUNT ON;\nCREATE TABLE inner_t (id int)"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(moduleSummaries(c, test.sql), qt.DeepEquals, test.want)
		})
	}
}

// Where the end of a body cannot be told, or Ptah could not send the body
// whole, the file is refused.
func TestParseModuleBody_TransactSQL_FailurePath(t *testing.T) {
	const refusal = "can be part of the body or stand after it, and no GO line follows"
	tests := []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name:    "a table after an IF block",
			sql:     "CREATE PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1; END\nCREATE TABLE next (id int);\n",
			wantErr: "line 2, column 1: cannot tell where the routine body ends: CREATE " + refusal + ".*",
		},
		{
			name:    "a table after a statement that follows a block",
			sql:     "CREATE TRIGGER trg ON t AFTER INSERT AS BEGIN SELECT 1; END\nPRINT 'done'\nCREATE TABLE next (id int);\n",
			wantErr: "line 3, column 1: trigger trg: cannot tell where the routine body ends: CREATE " + refusal + ".*",
		},
		{
			name:    "a table after a body with no block",
			sql:     "CREATE PROCEDURE p AS SET NOCOUNT ON;\nCREATE TABLE next (id int);\n",
			wantErr: "line 2, column 1: cannot tell where the routine body ends: CREATE " + refusal + ".*",
		},
		{
			name:    "a guarded table after a body with no block",
			sql:     "CREATE PROCEDURE p AS SET NOCOUNT ON;\nIF OBJECT_ID('next') IS NULL\nBEGIN\n  CREATE TABLE next (id int);\nEND\n",
			wantErr: "line 4, column 3: cannot tell where the routine body ends: CREATE " + refusal + ".*",
		},
		{
			name:    "a grant after a WHILE block",
			sql:     "CREATE PROCEDURE p AS WHILE 1 = 0 BEGIN SELECT 1; END\nGRANT SELECT ON t TO guest;\n",
			wantErr: "line 2, column 1: cannot tell where the routine body ends: GRANT " + refusal + ".*",
		},
		{
			name:    "a comment call after an IF block",
			sql:     "CREATE PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1; END\nEXEC sys.sp_addextendedproperty N'MS_Description', N'x', N'SCHEMA', N'dbo';\n",
			wantErr: "line 2, column 1: cannot tell where the routine body ends: EXEC " + refusal + ".*",
		},
		{
			name:    "a statement after a semicolon that follows the block of the body",
			sql:     "CREATE PROCEDURE p AS BEGIN SELECT 1; END;\nDELETE FROM t;\nGO\n",
			wantErr: "line 2, column 1: the routine body goes on after a semicolon.*",
		},
		{
			name:    "a second statement after the block of a trigger's body",
			sql:     "CREATE TRIGGER trg ON t AFTER INSERT AS BEGIN SELECT 1; END\nSELECT 2;\nDELETE FROM t;\n",
			wantErr: "line 3, column 1: trigger trg: the routine body goes on after a semicolon.*",
		},
		{
			name:    "a declaration after a block, before GO",
			sql:     "CREATE PROCEDURE p AS BEGIN SELECT 1; END;\nCREATE TABLE next (id int);\nGO\n",
			wantErr: "line 2, column 1: the routine body goes on after a semicolon.*",
		},
		{
			name:    "a statement after a TRY and a CATCH and their semicolon",
			sql:     "CREATE PROCEDURE p AS BEGIN TRY SELECT 1; END TRY BEGIN CATCH SELECT 2; END CATCH;\nRETURN;\n",
			wantErr: "line 2, column 1: the routine body goes on after a semicolon.*",
		},
		{
			name:    "a block that no END closes",
			sql:     "CREATE PROCEDURE p AS BEGIN SELECT 1;\nGO\n",
			wantErr: ".*unterminated CREATE routine body",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := parser.NewParser(test.sql, parser.WithDialect(platform.SQLServer)).Parse()

			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// A statement a splitter or a linter cut is one batch already, so a routine in
// it runs to the end of the text: nothing of it is refused or read on its own.
func TestParseModuleBody_TransactSQL_SingleBatch(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "a table a procedure with an IF block creates",
			sql:  "CREATE PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1; END\nCREATE TABLE inner_t (id int);",
			want: []string{"procedure: IF 1 = 1 BEGIN SELECT 1; END\nCREATE TABLE inner_t (id int)"},
		},
		{
			name: "statements after the block of a body a linter keeps whole",
			sql:  "CREATE PROCEDURE p AS BEGIN DELETE FROM t; END;\nSELECT 1;",
			want: []string{"procedure: BEGIN DELETE FROM t; END;\nSELECT 1"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect(platform.SQLServer), parser.WithSingleBatch()).Parse()

			c.Assert(err, qt.IsNil)
			c.Assert(statements.Statements, qt.HasLen, 1)
			c.Assert(moduleSummary(statements.Statements[0]), qt.Equals, test.want[0])
		})
	}
}
