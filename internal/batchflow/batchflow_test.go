package batchflow_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/batchflow"
)

// found is a finding as a test reads it: the line of the RETURN or GOTO, and
// what the finding says about it.
type found struct {
	Kind  batchflow.Kind
	Line  int
	Label string
}

// findOn returns what [batchflow.Find] reports for script on dialect, each
// finding on its line.
func findOn(script, dialect string) []found {
	result := make([]found, 0)
	for _, finding := range batchflow.Find(script, dialect) {
		result = append(result, found{Kind: finding.Kind, Line: strings.Count(script[:finding.Offset], "\n") + 1, Label: finding.Label})
	}
	return result
}

// TestFind_ReportsWhatACutBatchChanges reads scripts whose RETURN or GOTO
// acts on another set of statements once the batch is sent as pieces: a
// RETURN with statements after its piece, which run anyway, and a GOTO whose
// label is in another piece, which the server refuses (Msg 133). The guard
// RETURN is the migration of stokaro/ptah#7066.
func TestFind_ReportsWhatACutBatchChanges(t *testing.T) {
	tests := []struct {
		name   string
		script string
		want   []found
	}{
		{
			name:   "end of TRY",
			script: "BEGIN TRY\n IF EXISTS (SELECT 1 FROM dbo.done) RETURN;\nEND TRY\nBEGIN CATCH\n THROW;\nEND CATCH;\nDROP TABLE dbo.a;",
			want:   []found{{Kind: batchflow.Return, Line: 2}},
		}, {
			name:   "end of IF before ELSE",
			script: "IF EXISTS (SELECT 1 FROM dbo.done)\nBEGIN\n PRINT 'done';\n RETURN;\nEND\nELSE\nBEGIN\n PRINT 'go';\nEND;\nDROP TABLE dbo.a;",
			want:   []found{{Kind: batchflow.Return, Line: 4}},
		}, {
			name: "a guard RETURN before an ALTER TABLE and an UPDATE",
			script: "CREATE TABLE dbo.t (id int);\nINSERT INTO dbo.t (id) VALUES (1);\n" +
				"IF COL_LENGTH('dbo.t', 'c') IS NOT NULL RETURN;\nALTER TABLE dbo.t ADD c int;\nUPDATE dbo.t SET c = 0;\n",
			want: []found{{Kind: batchflow.Return, Line: 3}},
		},
		{
			name:   "a RETURN in an IF block with statements after the block",
			script: "IF OBJECT_ID(N'dbo.t') IS NOT NULL\nBEGIN\n  PRINT N'skip';\n  RETURN;\nEND;\nCREATE TABLE dbo.t (id int);\n",
			want:   []found{{Kind: batchflow.Return, Line: 4}},
		},
		{
			name:   "a forward GOTO",
			script: "CREATE TABLE dbo.g (v int);\nGOTO done;\nINSERT INTO dbo.g VALUES (1);\ndone:\nINSERT INTO dbo.g VALUES (2);\n",
			want:   []found{{Kind: batchflow.Goto, Line: 2, Label: "done"}},
		},
		{
			name:   "a label a GOTO returns to",
			script: "again:\nINSERT INTO dbo.g VALUES (1);\nIF (SELECT COUNT(*) FROM dbo.g) < 3 GOTO again;\n",
			want:   []found{{Kind: batchflow.Goto, Line: 3, Label: "again"}},
		},
		{
			name:   "a bracketed label and the GOTO in another piece",
			script: "GOTO [the end];\nSELECT 1;\n[the end]:\nSELECT 2;\n",
			want:   []found{{Kind: batchflow.Goto, Line: 1, Label: "[the end]"}},
		},
		{
			name:   "a scope qualifier is not a label",
			script: "BEGIN\n  GOTO OBJECT;\n  GRANT SELECT ON OBJECT::dbo.t TO app;\nEND;\n",
			want:   []found{{Kind: batchflow.Goto, Line: 2, Label: "OBJECT"}},
		},
		{
			name:   "a RETURN in a batch a GO repeats",
			script: "IF 1 = 1 RETURN;\nSELECT 1;\nGO 2\n",
			want:   []found{{Kind: batchflow.Return, Line: 1}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := findOn(test.script, "sqlserver")

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestFind_KeepsWhatOnePieceHolds reads scripts whose RETURN, GOTO and label
// act within the piece Ptah sends them in, so cutting the batch changes
// nothing they do, and scripts of a dialect whose text is not T-SQL.
func TestFind_KeepsWhatOnePieceHolds(t *testing.T) {
	tests := []struct {
		name    string
		script  string
		dialect string
	}{
		{
			name:    "statements after ELSE in the enclosing block",
			script:  "BEGIN IF 1=1 RETURN; ELSE PRINT 'x'; PRINT 'y'; END;\nSELECT 2;",
			dialect: "sqlserver",
		}, {
			name: "the RETURN and the statements it guards in one block",
			script: "CREATE TABLE dbo.t (id int);\nBEGIN\n  IF COL_LENGTH('dbo.t', 'c') IS NOT NULL RETURN;\n" +
				"  ALTER TABLE dbo.t ADD c int;\n  EXEC(N'UPDATE dbo.t SET c = 0');\nEND;\n",
			dialect: "sqlserver",
		},
		{
			name: "a RETURN that guards the statements after it in its block, with a statement after the block",
			script: "BEGIN\n  IF COL_LENGTH('dbo.t', 'c') IS NOT NULL RETURN;\n  ALTER TABLE dbo.t ADD c int;\nEND;\n" +
				"INSERT INTO dbo.t (id) VALUES (2);\n",
			dialect: "sqlserver",
		},
		{
			name:    "a RETURN in the last piece of its batch",
			script:  "CREATE TABLE dbo.t (id int);\nIF OBJECT_ID(N'dbo.u') IS NOT NULL RETURN;\n",
			dialect: "sqlserver",
		},
		{
			name:    "a GO ends the batch of the RETURN",
			script:  "IF OBJECT_ID(N'dbo.u') IS NOT NULL RETURN;\nGO\nCREATE TABLE dbo.t (id int);\n",
			dialect: "sqlserver",
		},
		{
			name:    "a GOTO and its label in one block",
			script:  "BEGIN\n  GOTO done;\n  INSERT INTO dbo.g VALUES (1);\n  done:\n  INSERT INTO dbo.g VALUES (2);\nEND;\nSELECT 1;\n",
			dialect: "sqlserver",
		},
		{
			name: "a procedure body",
			script: "CREATE OR ALTER PROCEDURE dbo.p AS\nBEGIN\n  IF 1 = 1 RETURN;\n  GOTO done;\n  SELECT 1;\n  done:\n  SELECT 2;\nEND;\n" +
				"CREATE TABLE dbo.t (id int);\n",
			dialect: "sqlserver",
		},
		{
			name:    "a procedure body with no BEGIN, which runs to the GO",
			script:  "CREATE PROCEDURE dbo.p AS\nIF 1 = 1 RETURN;\nSELECT 1;\nGO\nCREATE TABLE dbo.t (id int);\n",
			dialect: "sqlserver",
		},
		{
			name:    "a RETURN that ends a procedure body, with a statement after the procedure",
			script:  "CREATE PROCEDURE dbo.p AS\nBEGIN\n  SELECT 1;\n  RETURN;\nEND;\nCREATE TABLE dbo.t (id int);\n",
			dialect: "sqlserver",
		},
		{
			name: "a trigger body",
			script: "CREATE TRIGGER dbo.tr ON dbo.t AFTER INSERT AS\nBEGIN\n  IF @@ROWCOUNT = 0 RETURN;\n  SELECT 1;\nEND;\n" +
				"CREATE TABLE dbo.u (id int);\n",
			dialect: "sqlserver",
		},
		{
			name: "a function body",
			script: "CREATE FUNCTION dbo.f() RETURNS int AS\nBEGIN\n  RETURN 1;\nEND;\n" +
				"CREATE TABLE dbo.t (id int);\n",
			dialect: "sqlserver",
		},
		{
			name:    "a RETURN and a GOTO in a string",
			script:  "EXEC(N'IF 1 = 1 RETURN; GOTO x;');\nSELECT 1;\n",
			dialect: "sqlserver",
		},
		{
			name:    "a dialect whose text is not T-SQL",
			script:  "IF 1 = 1 RETURN;\nSELECT 1;\n",
			dialect: "postgres",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := findOn(test.script, test.dialect)

			c.Assert(got, qt.DeepEquals, make([]found, 0))
		})
	}
}

// TestMessage names, for each kind, what the server does with the statement
// Ptah sends and the block that keeps its effect.
func TestMessage(t *testing.T) {
	c := qt.New(t)

	returned := batchflow.Message(batchflow.Finding{Kind: batchflow.Return})
	jumped := batchflow.Message(batchflow.Finding{Kind: batchflow.Goto, Label: "done"})

	c.Assert(returned, qt.Matches, `Ptah sends each statement of a SQL Server batch on its own, so this RETURN ends only its own statement .*BEGIN \.\.\. END block.*EXEC`)
	c.Assert(jumped, qt.Matches, `.*this GOTO cannot reach the label done in another statement and the server refuses it \(Msg 133\); .*BEGIN \.\.\. END block`)
}
