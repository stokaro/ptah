package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
)

// mixedProcedure is a procedure whose body is more than the block it holds, so
// the END of that block does not end the body.
const mixedProcedure = "CREATE PROCEDURE p AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END;"

// A script states where the body of a routine ends with a GO line or a
// delimiter it declared, and leaves nothing untold where no declaration follows
// a block, where the body is one block, or where the statement after the body
// must open its batch. An engine whose routine bodies are not Transact-SQL is
// not asked.
func TestVerifyRoutineBodiesEnd_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		script  string
	}{
		{name: "GO before the table", dialect: platform.SQLServer, script: mixedProcedure + "\nGO\nCREATE TABLE t (id int);\n"},
		{name: "GO after the table", dialect: platform.SQLServer, script: mixedProcedure + "\nCREATE TABLE t (id int);\nGO\n"},
		{name: "GO after the table at the end of the text", dialect: platform.SQLServer, script: mixedProcedure + "\nCREATE TABLE t (id int);\ngo"},
		{name: "GO after both, with statements between", dialect: platform.SQLServer, script: mixedProcedure + "\nCREATE TABLE t (id int);\nINSERT INTO t VALUES (1);\nGO\nSELECT 1;\n"},
		{name: "a declared delimiter before the table", dialect: platform.SQLServer, script: "DELIMITER $$\n" + mixedProcedure + "\n$$\nCREATE TABLE t (id int);\n$$\n"},
		{name: "a declared delimiter after the table", dialect: platform.SQLServer, script: "DELIMITER $$\n" + mixedProcedure + "\nCREATE TABLE t (id int);\n$$\n"},
		{name: "a file delimiter", dialect: platform.SQLServer, script: "-- atlas:delimiter \\n\\n\n\n" + mixedProcedure + "\n\nCREATE TABLE t (id int);\n"},
		{name: "a temporary table", dialect: platform.SQLServer, script: mixedProcedure + "\nCREATE TABLE #t (id int);\n"},
		{name: "a table variable", dialect: platform.SQLServer, script: mixedProcedure + "\nDECLARE @t TABLE (id int);\n"},
		{name: "dynamic SQL", dialect: platform.SQLServer, script: mixedProcedure + "\nEXEC ('CREATE TABLE t (id int)');\n"},
		{name: "a body that is one block", dialect: platform.SQLServer, script: "CREATE PROCEDURE p AS BEGIN SELECT 1; END;\nCREATE TABLE t (id int);\n"},
		{name: "a body that is one block with no semicolon", dialect: platform.SQLServer, script: "CREATE PROCEDURE p AS BEGIN SELECT 1; END\nCREATE TABLE t (id int);\n"},
		{name: "a body with no block", dialect: platform.SQLServer, script: "CREATE PROCEDURE p AS SET NOCOUNT ON;\nGO\nCREATE TABLE t (id int);\n"},
		{name: "a declaration in the body's own ELSE", dialect: platform.SQLServer, script: "CREATE PROCEDURE p @a int AS IF @a = 1 BEGIN SELECT 1; END ELSE CREATE TABLE t (id int);\n"},
		{name: "a guarded table after a body that is one block", dialect: platform.SQLServer, script: "CREATE PROCEDURE p AS BEGIN SELECT 1; END;\nIF OBJECT_ID('t') IS NULL BEGIN CREATE TABLE t (id int); END;\n"},
		{name: "a view after the body", dialect: platform.SQLServer, script: mixedProcedure + "\nCREATE VIEW v AS SELECT 1 AS n;\nCREATE TABLE t (id int);\n"},
		{name: "a function", dialect: platform.SQLServer, script: "CREATE FUNCTION f() RETURNS int AS BEGIN RETURN 1; END;\nCREATE TABLE t (id int);\n"},
		{name: "a script of plain statements", dialect: platform.SQLServer, script: "IF 1 = 1 BEGIN SELECT 1; END;\nCREATE TABLE t (id int);\n"},
		{name: "a batch the reader cannot follow", dialect: platform.SQLServer, script: "SELECT (1;\n" + mixedProcedure + "\nSELECT 1;\n"},
		{name: "no text", dialect: platform.SQLServer},
		{name: "another engine", dialect: platform.MySQL, script: mixedProcedure + "\nCREATE TABLE t (id int);\n"},
		{name: "no engine", script: mixedProcedure + "\nCREATE TABLE t (id int);\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqlutil.VerifyRoutineBodiesEnd(test.script, test.dialect), qt.IsNil)
		})
	}
}

// The refusal names the first declaration that may or may not be part of a
// body, at its place in the text as written, and says what to write.
func TestVerifyRoutineBodiesEnd_FailurePath(t *testing.T) {
	const refusal = " can be part of the body or stand after it, and no GO line follows. " +
		"SQL Server reads it as part of the body; write GO where the body ends"
	tests := []struct {
		name       string
		script     string
		wantLine   int
		wantColumn int
		wantErr    string
	}{
		{
			name:       "a table after a procedure",
			script:     mixedProcedure + "\nCREATE TABLE t (id int);\n",
			wantLine:   2,
			wantColumn: 1,
			wantErr:    "line 2, column 1: cannot tell where the routine body ends: CREATE" + refusal,
		},
		{
			name:       "a table after a body with no block",
			script:     "CREATE PROCEDURE p AS SET NOCOUNT ON;\nCREATE TABLE t (id int);\n",
			wantLine:   2,
			wantColumn: 1,
			wantErr:    "line 2, column 1: cannot tell where the routine body ends: CREATE" + refusal,
		},
		{
			name:       "a guarded table",
			script:     mixedProcedure + "\nIF OBJECT_ID('t') IS NULL\nBEGIN\n  CREATE TABLE t (id int);\nEND;\n",
			wantLine:   4,
			wantColumn: 3,
			wantErr:    "line 4, column 3: cannot tell where the routine body ends: CREATE" + refusal,
		},
		{
			name:       "a grant on the same line as a trigger",
			script:     "CREATE TRIGGER trg ON t AFTER INSERT AS IF 1 = 1 BEGIN SELECT 1; END; GRANT SELECT ON t TO guest;",
			wantLine:   1,
			wantColumn: 71,
			wantErr:    "line 1, column 71: cannot tell where the routine body ends: GRANT" + refusal,
		},
		{
			name:       "a table in the last of three batches",
			script:     "CREATE TABLE a (id int);\nGO\n" + mixedProcedure + "\nCREATE TABLE b (id int);\nGO\n-- the last\n" + mixedProcedure + "\n  CREATE TABLE c (id int);\n",
			wantLine:   8,
			wantColumn: 3,
			wantErr:    "line 8, column 3: cannot tell where the routine body ends: CREATE" + refusal,
		},
		{
			name:       "the first of two",
			script:     mixedProcedure + "\nCREATE TABLE b (id int);\nCREATE VIEW v AS SELECT 1 AS n;\n" + mixedProcedure + "\nCREATE TABLE c (id int);\n",
			wantLine:   2,
			wantColumn: 1,
			wantErr:    "line 2, column 1: cannot tell where the routine body ends: CREATE" + refusal,
		},
		{
			name:       "after a declared delimiter is put back",
			script:     "DELIMITER $$\nCREATE TABLE a (id int)$$\nDELIMITER ;\n" + mixedProcedure + "\nCREATE TABLE b (id int);\n",
			wantLine:   5,
			wantColumn: 1,
			wantErr:    "line 5, column 1: cannot tell where the routine body ends: CREATE" + refusal,
		},
		{
			name:       "in a batch the reader cannot follow",
			script:     "SELECT (1;\n" + mixedProcedure + "\nCREATE TABLE t (id int);\n",
			wantLine:   3,
			wantColumn: 1,
			wantErr:    "line 3, column 1: cannot tell where the routine body ends: CREATE" + refusal,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := sqlutil.VerifyRoutineBodiesEnd(test.script, "mssql")

			c.Assert(err, qt.ErrorIs, sqlutil.ErrAmbiguousRoutineBody)
			var position *sqlutil.PositionError
			c.Assert(err, qt.ErrorAs, &position)
			c.Assert(position.Line, qt.Equals, test.wantLine)
			c.Assert(position.Column, qt.Equals, test.wantColumn)
			c.Assert(err.Error(), qt.Equals, test.wantErr)
		})
	}
}

// A routine whose body is one block ends at its END with no semicolon too,
// where a declaration follows it, and a GO line after the declaration keeps it
// in the body. A delimiter the script declared ends a statement whatever a
// routine in it holds open.
func TestSplitStatementsWithCommentsForDialect_SQLServerRoutineEnd(t *testing.T) {
	const block = "CREATE PROCEDURE p AS BEGIN SELECT 1; END"
	tests := []struct {
		name   string
		script string
		want   []string
	}{
		{
			name:   "a table after a block with no semicolon",
			script: block + "\nCREATE TABLE t (id int);\n",
			want:   []string{block, "CREATE TABLE t (id int)"},
		},
		{
			name:   "a grant after a block with no semicolon",
			script: block + "\n-- readers\nGRANT EXECUTE ON p TO guest;\nSELECT 1;\n",
			want:   []string{block, "-- readers\nGRANT EXECUTE ON p TO guest", "SELECT 1"},
		},
		{
			name:   "a GO line after the table",
			script: block + "\nCREATE TABLE t (id int);\nGO\nSELECT 1;\n",
			want:   []string{block + "\nCREATE TABLE t (id int)", "SELECT 1"},
		},
		{
			name:   "a mixed body, and the table a statement of its own",
			script: mixedProcedure + "\nGO\nCREATE TABLE t (id int);\n",
			want:   []string{mixedProcedure, "CREATE TABLE t (id int)"},
		},
		{
			name:   "a mixed body that holds the table",
			script: mixedProcedure + "\nCREATE TABLE t (id int);\nGO\n",
			want:   []string{mixedProcedure + "\nCREATE TABLE t (id int);"},
		},
		{
			name:   "a mixed body a declared delimiter ends",
			script: "DELIMITER $$\n" + mixedProcedure + "\n$$\nCREATE TABLE t (id int);\n$$\nDELIMITER ;\nSELECT 1;\n",
			want:   []string{mixedProcedure, "CREATE TABLE t (id int)", "SELECT 1"},
		},
		{
			name:   "a mixed body with no semicolon that a declared delimiter ends",
			script: "DELIMITER $$\nCREATE PROCEDURE p AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END$$\nCREATE TABLE t (id int)$$\n",
			want:   []string{"CREATE PROCEDURE p AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END", "CREATE TABLE t (id int)"},
		},
		{
			name:   "a mixed body that ends at the delimiter of the file",
			script: "-- atlas:delimiter \\n\\n\n\n" + mixedProcedure + "\n\nCREATE TABLE t (id int);\n",
			want:   []string{mixedProcedure, "CREATE TABLE t (id int)"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := sqlutil.SplitStatementsWithCommentsForDialect(test.script, platform.SQLServer)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}
