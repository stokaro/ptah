package sqlserverbatch_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlserverbatch"
)

// A routine ends before its batch does at the END of a body that is one block,
// where a declaration follows it, and before a statement that must open its
// batch. The row writes what the routine is; the rest of the text is what
// follows it.
func TestRoutineEnd_EndsSooner(t *testing.T) {
	tests := []struct {
		name    string
		routine string
		rest    string
	}{
		{name: "a table after a block", routine: "CREATE PROCEDURE p AS BEGIN SELECT 1; END", rest: "\nCREATE TABLE t (id int);"},
		{name: "a table after a block and a semicolon", routine: "CREATE PROC p AS BEGIN SELECT 1; END", rest: ";\nCREATE TABLE t (id int);"},
		{name: "a grant after a block", routine: "ALTER PROCEDURE p AS BEGIN SELECT 1; END", rest: "\nGRANT EXECUTE ON p TO guest;"},
		{name: "a denial after a block", routine: "CREATE OR ALTER PROCEDURE p AS BEGIN SELECT 1; END", rest: "\nDENY EXECUTE ON p TO guest;"},
		{name: "a table after a TRY and a CATCH", routine: "CREATE PROCEDURE p AS BEGIN TRY SELECT 1; END TRY BEGIN CATCH SELECT 2; END CATCH", rest: "\nCREATE TABLE t (id int);"},
		{name: "a table after the block of a trigger", routine: "CREATE TRIGGER trg ON t AFTER INSERT AS BEGIN SELECT 1; END", rest: "\nALTER TABLE t ADD n int;"},
		{name: "a comment call after a block", routine: "CREATE PROCEDURE p AS BEGIN SELECT 1; END", rest: "\nEXEC sys.sp_addextendedproperty N'MS_Description', N'x', N'SCHEMA', N'dbo';"},
		{name: "a table after a block that holds a CASE", routine: "CREATE PROCEDURE p AS BEGIN SELECT CASE WHEN 1 = 1 THEN 1 END; END", rest: "\nCREATE TABLE t (id int);"},
		{name: "a table after a block with names that are words", routine: "CREATE PROCEDURE p AS BEGIN SELECT [end], [begin], [case] FROM t; END", rest: "\nCREATE TABLE t (id int);"},
		{name: "a comment before the routine", routine: "-- the first\n/* one */ CREATE PROCEDURE p AS BEGIN SELECT 1; END", rest: "\nCREATE TABLE t (id int);"},
		{name: "a trigger after a body with no block", routine: "CREATE PROCEDURE p AS SET NOCOUNT ON;", rest: "\nCREATE TRIGGER trg ON t AFTER INSERT AS SET NOCOUNT ON;"},
		{name: "a view after a mixed body", routine: "CREATE PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1; END", rest: "\nCREATE VIEW v AS SELECT 1 AS n;"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			end, ends, err := sqlserverbatch.RoutineEnd(test.routine+test.rest, false)

			c.Assert(err, qt.IsNil)
			c.Assert(ends, qt.IsTrue)
			c.Assert((test.routine + test.rest)[:end], qt.Equals, test.routine)
		})
	}
}

// A routine runs to the end of its text where nothing in it declares an
// object, where the script states the end after the declaration, and where the
// text is not a procedure or a trigger.
func TestRoutineEnd_RunsToTheEnd(t *testing.T) {
	const mixed = "CREATE PROCEDURE p AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END;\n"
	tests := []struct {
		name   string
		text   string
		stated bool
	}{
		{name: "a declaration a GO line ends the batch after", text: mixed + "CREATE TABLE t (id int);", stated: true},
		{name: "a declaration after one block, a GO line after both", text: "CREATE PROCEDURE p AS BEGIN SELECT 1; END\nCREATE TABLE t (id int);", stated: true},
		{name: "a temporary table", text: mixed + "CREATE TABLE #t (id int);"},
		{name: "a bracketed temporary table", text: mixed + "CREATE TABLE [#t] (id int);"},
		{name: "a temporary table in tempdb", text: mixed + "CREATE TABLE tempdb..#t (id int);"},
		{name: "an index on a temporary table", text: mixed + "CREATE INDEX i ON #t (id);"},
		{name: "an index on a temporary table, its database named", text: mixed + "CREATE UNIQUE NONCLUSTERED INDEX [i] ON [tempdb].[dbo].[#t] ([id]);"},
		{name: "a global temporary table", text: mixed + "CREATE TABLE ##t (id int);"},
		{name: "an altered temporary table", text: mixed + "ALTER TABLE #t ADD n int;"},
		{name: "a table variable", text: mixed + "DECLARE @t TABLE (id int);\nINSERT INTO @t VALUES (1);"},
		{name: "dynamic SQL", text: mixed + "EXEC ('CREATE TABLE t (id int)');"},
		{name: "dynamic SQL through sp_executesql", text: mixed + "EXEC sp_executesql N'CREATE TABLE t (id int)';"},
		{name: "a call of another procedure", text: mixed + "EXEC dbo.other @a = 1;"},
		{name: "a call that logs a CREATE SCHEMA", text: mixed + "EXEC dbo.log 'CREATE SCHEMA done';"},
		{name: "a schema whose name a parameter holds", text: mixed + "EXEC ('CREATE SCHEMA ' + @name);"},
		{name: "a schema created whatever holds", text: mixed + "EXEC ('CREATE SCHEMA [app]');"},
		{name: "a guarded role in dynamic SQL", text: mixed + "IF DATABASE_PRINCIPAL_ID('app') IS NULL EXEC ('CREATE ROLE [app]');"},
		{name: "a guarded table in dynamic SQL", text: mixed + "IF OBJECT_ID('t') IS NULL EXEC ('CREATE TABLE [t] (id int)');"},
		{name: "a declaration that is the whole body", text: "CREATE PROCEDURE p AS CREATE TABLE t (id int); IF 1 = 1 BEGIN SELECT 1; END;"},
		{name: "a declaration in the block that is the body", text: "CREATE PROCEDURE p AS BEGIN SELECT 1; IF 1 = 1 BEGIN CREATE TABLE t (id int); END; END;"},
		{name: "a declaration the first IF runs", text: "CREATE PROCEDURE p @a int AS IF @a = 1 CREATE TABLE t (id int);"},
		{name: "a declaration in the block the first IF runs", text: "CREATE PROCEDURE p AS IF EXISTS (SELECT 1 FROM u) BEGIN CREATE TABLE t (id int); END;"},
		{name: "a declaration the first WHILE runs", text: "CREATE PROCEDURE p AS WHILE 1 = 0 CREATE TABLE t (id int);"},
		{name: "a declaration in a trigger's block under a condition", text: "CREATE TRIGGER trg ON u AFTER UPDATE AS IF UPDATE (id) BEGIN CREATE TABLE t (id int); END;"},
		{name: "a declaration the ELSE after a block runs", text: "CREATE PROCEDURE p @a int AS IF @a = 1 BEGIN SELECT 1; END ELSE CREATE TABLE t (id int);"},
		{name: "a declaration the ELSE after a statement runs", text: "CREATE PROCEDURE p @a int AS IF @a = 1 INSERT INTO u SELECT 1; ELSE ALTER TABLE t ADD n int;"},
		{name: "a declaration in the block of an ELSE", text: "CREATE PROCEDURE p @a int AS IF @a = 1 SELECT 1 ELSE BEGIN CREATE TABLE t (id int); END;"},
		{name: "a declaration an ELSE IF runs", text: "CREATE PROCEDURE p @a int AS IF @a = 1 SELECT 1 ELSE IF @a = 2 CREATE TABLE t (id int);"},
		{name: "a declaration in the CATCH block of the body", text: "CREATE PROCEDURE p AS BEGIN TRY SELECT 1; END TRY BEGIN CATCH CREATE TABLE t (id int); END CATCH;"},
		{name: "a name that is a declaration's word", text: mixed + "SELECT [create], [alter] FROM t;"},
		{name: "a name that is an END", text: "CREATE PROCEDURE p AS SELECT [begin], [end] FROM t;"},
		{name: "a declaration in a comment", text: mixed + "-- CREATE TABLE t (id int);\nSELECT 1;"},
		{name: "a declaration in a string", text: mixed + "SELECT 'x CREATE TABLE t (id int)';"},
		{name: "a permission named CREATE TABLE", text: "CREATE PROCEDURE p AS REVOKE GRANT OPTION FOR CREATE TABLE FROM guest;"},
		{name: "an altered index", text: mixed + "ALTER INDEX ALL ON t REBUILD;"},
		{name: "ordinary statements", text: mixed + "UPDATE t SET n = 1;\nDELETE FROM t;"},
		{name: "a function", text: "CREATE FUNCTION f() RETURNS int AS BEGIN RETURN 1; END\nCREATE TABLE t (id int);"},
		{name: "a view", text: "CREATE VIEW v AS SELECT CASE WHEN 1 = 1 THEN 1 END AS n;"},
		{name: "a script", text: "IF 1 = 1 BEGIN SELECT 1; END;\nCREATE TABLE t (id int);"},
		{name: "no statement", text: "-- a comment\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, ends, err := sqlserverbatch.RoutineEnd(test.text, test.stated)

			c.Assert(err, qt.IsNil)
			c.Assert(ends, qt.IsFalse)
		})
	}
}

// A declaration in a statement after the body's first leaves the end of the
// body untold, unless the body is one block and the declaration follows it.
func TestRoutineEnd_FailurePath(t *testing.T) {
	const refusal = " can be part of the body or stand after it, and no GO line follows. " +
		"SQL Server reads it as part of the body; write GO where the body ends"
	tests := []struct {
		name        string
		routine     string
		declaration string
		wantKeyword string
	}{
		{name: "a table after an IF block", routine: "CREATE PROCEDURE p AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END;\n", declaration: "CREATE TABLE t (id int);", wantKeyword: "CREATE"},
		{name: "a lowercase script", routine: "create procedure p as set nocount on; if 1 = 1 begin select 1; end;\n", declaration: "create table t (id int);", wantKeyword: "CREATE"},
		{name: "a table after a statement that follows the first block", routine: "CREATE TRIGGER trg ON t AFTER INSERT AS BEGIN SELECT 1; END\nPRINT 'done'\n", declaration: "CREATE TABLE t (id int);", wantKeyword: "CREATE"},
		{name: "a grant after a WHILE block", routine: "ALTER PROCEDURE p AS WHILE 1 = 0 BEGIN SELECT 1; END\n", declaration: "GRANT SELECT ON t TO guest;", wantKeyword: "GRANT"},
		{name: "a denial", routine: "CREATE OR ALTER PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1; END;\n", declaration: "DENY SELECT ON t TO guest;", wantKeyword: "DENY"},
		{name: "a revocation", routine: "CREATE PROC p AS IF 1 = 1 BEGIN SELECT 1; END;\n", declaration: "REVOKE SELECT ON t FROM guest;", wantKeyword: "REVOKE"},
		{name: "an altered table", routine: "CREATE PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1; END;\n", declaration: "ALTER TABLE t ADD n int;", wantKeyword: "ALTER"},
		{name: "an altered table before a statement on a temporary one", routine: "CREATE PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1; END;\n", declaration: "ALTER TABLE t ADD n int INSERT INTO #t VALUES (1);", wantKeyword: "ALTER"},
		{name: "an index", routine: "CREATE PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1; END;\n", declaration: "CREATE INDEX i ON dbo.t (id) INSERT INTO #t VALUES (1);", wantKeyword: "CREATE"},
		{name: "a sequence", routine: "CREATE PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1; END;\n", declaration: "CREATE SEQUENCE s;", wantKeyword: "CREATE"},
		{name: "a comment call whose result is kept", routine: "CREATE PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1; END;\n", declaration: "EXEC @rc = [app].[sys].[sp_addextendedproperty] N'MS_Description', N'x';", wantKeyword: "EXEC"},
		{name: "a comment call", routine: "CREATE PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1; END;\n", declaration: "EXEC sp_addextendedproperty N'MS_Description', N'x', N'SCHEMA', N'dbo';", wantKeyword: "EXEC"},
		{name: "a table after a body with no block", routine: "CREATE PROCEDURE p AS SELECT 1;\n", declaration: "CREATE TABLE t (id int);", wantKeyword: "CREATE"},
		{name: "a table after a body with no block and no semicolon", routine: "CREATE PROCEDURE p AS SET NOCOUNT ON\n", declaration: "CREATE TABLE t (id int)", wantKeyword: "CREATE"},
		{name: "a grant after a body with no block", routine: "CREATE PROCEDURE p AS SELECT 1;\n", declaration: "GRANT EXECUTE ON p TO guest;", wantKeyword: "GRANT"},
		{name: "a table between two statements", routine: "CREATE PROCEDURE p AS SELECT 1; ", declaration: "CREATE TABLE t (id int); SELECT 2;", wantKeyword: "CREATE"},
		{name: "a guarded table after a mixed body", routine: "CREATE PROCEDURE p AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END;\nIF OBJECT_ID(N't') IS NULL\nBEGIN\n  ", declaration: "CREATE TABLE t (id int);\nEND", wantKeyword: "CREATE"},
		{name: "a guarded table with no block", routine: "CREATE PROCEDURE p AS SELECT 1;\nIF OBJECT_ID(N't') IS NULL ", declaration: "CREATE TABLE t (id int);", wantKeyword: "CREATE"},
		{name: "a guarded table after a block with no semicolon", routine: "CREATE PROCEDURE p AS BEGIN SELECT 1; END\nIF OBJECT_ID(N't') IS NULL BEGIN ", declaration: "CREATE TABLE t (id int); END", wantKeyword: "CREATE"},
		{name: "a table the ELSE of a later IF runs", routine: "CREATE PROCEDURE p AS SELECT 1; IF OBJECT_ID(N't') IS NOT NULL DELETE FROM t ELSE ", declaration: "CREATE TABLE t (id int);", wantKeyword: "CREATE"},
		{name: "a table after the statement an ELSE runs", routine: "CREATE PROCEDURE p @a int AS IF @a = 1 SELECT 1 ELSE SELECT 2\n", declaration: "CREATE TABLE t (id int);", wantKeyword: "CREATE"},
		{name: "a table after the first IF and its block", routine: "CREATE PROCEDURE p @a int AS IF @a = 1 BEGIN SELECT 1; END ELSE BEGIN SELECT 2; END\n", declaration: "CREATE TABLE t (id int);", wantKeyword: "CREATE"},
		{name: "a table in a CATCH block of a later statement", routine: "CREATE PROCEDURE p AS SELECT 1; BEGIN TRY SELECT 2; END TRY BEGIN CATCH ", declaration: "CREATE TABLE t (id int); END CATCH;", wantKeyword: "CREATE"},
		{name: "a schema as Ptah writes it", routine: "CREATE PROCEDURE p AS IF 1 = 1 BEGIN SELECT 1; END;\nIF SCHEMA_ID('app') IS NULL\n    ", declaration: "EXEC('CREATE SCHEMA [app]');", wantKeyword: "EXEC"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, ends, err := sqlserverbatch.RoutineEnd(test.routine+test.declaration, false)

			c.Assert(ends, qt.IsFalse)
			c.Assert(err, qt.ErrorIs, sqlserverbatch.ErrAmbiguousBody)
			var ambiguous *sqlserverbatch.AmbiguousBodyError
			c.Assert(err, qt.ErrorAs, &ambiguous)
			c.Assert(ambiguous.Offset, qt.Equals, len(test.routine))
			c.Assert(ambiguous.Keyword, qt.Equals, test.wantKeyword)
			c.Assert(err.Error(), qt.Equals, "cannot tell where the routine body ends: "+test.wantKeyword+refusal)
		})
	}
}
