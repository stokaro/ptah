package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
)

// TestSplitStatementsWithCommentsForDialect_SQLServerEndsAStatementWhereTheServerDoes
// pins the pieces a T-SQL script is sent as, each a batch of its own. Each row
// is a shape that sqlcmd runs as written on SQL Server 2022 and 2025. Cut at
// every semicolon outside a routine body, the blocks and the MERGE rows fail
// there with Msg 102 or Msg 10713: a block cut at an inner semicolon leaves an
// END without its BEGIN, and a MERGE sent without its semicolon is refused.
// Cut at every statement the server reads, the rows with no semicolon between
// two statements fail with Msg 137, since a variable lives in its batch.
func TestSplitStatementsWithCommentsForDialect_SQLServerEndsAStatementWhereTheServerDoes(t *testing.T) {
	for _, test := range []struct {
		name   string
		script string
		want   []string
	}{
		{
			name:   "two statements with no semicolon between them",
			script: "CREATE TABLE dbo.a (id int) TRUNCATE TABLE dbo.x",
			want:   []string{"CREATE TABLE dbo.a (id int) TRUNCATE TABLE dbo.x"},
		},
		{
			name:   "a DECLARE and the statement that reads the variable",
			script: "DECLARE @n int = 1\nINSERT INTO dbo.t VALUES (@n);\nSELECT 1;",
			want:   []string{"DECLARE @n int = 1\nINSERT INTO dbo.t VALUES (@n)", "SELECT 1"},
		},
		{
			name:   "a statement and a procedure after it with no semicolon",
			script: "CREATE TABLE dbo.t (id int)\n-- the procedure\nCREATE PROCEDURE dbo.p AS BEGIN SELECT 1; END;\nSELECT 2;",
			want:   []string{"CREATE TABLE dbo.t (id int)", "-- the procedure\nCREATE PROCEDURE dbo.p AS BEGIN SELECT 1; END", "SELECT 2"},
		},
		{
			name:   "a statement and CREATE SCHEMA after it with no semicolon",
			script: "SELECT 1 CREATE SCHEMA s AUTHORIZATION dbo;",
			want:   []string{"SELECT 1", "CREATE SCHEMA s AUTHORIZATION dbo"},
		},
		{
			// A variable named by a keyword opens and closes no block.
			name:   "a procedure with variables named end and begin",
			script: "CREATE PROCEDURE dbo.p AS BEGIN DECLARE @end int = 1; SET @begin = @end; END;\nSELECT 2;",
			want:   []string{"CREATE PROCEDURE dbo.p AS BEGIN DECLARE @end int = 1; SET @begin = @end; END", "SELECT 2"},
		},
		{
			name:   "a block is one statement",
			script: "BEGIN\n  CREATE TABLE dbo.x (id int);\n  INSERT INTO dbo.x VALUES (1);\nEND;\nSELECT 1;\n",
			want:   []string{"BEGIN\n  CREATE TABLE dbo.x (id int);\n  INSERT INTO dbo.x VALUES (1);\nEND", "SELECT 1"},
		},
		{
			name:   "a nested block is part of the block around it",
			script: "BEGIN INSERT INTO dbo.t VALUES ('outer'); BEGIN INSERT INTO dbo.t VALUES ('inner'); END; END;\nSELECT 1;",
			want:   []string{"BEGIN INSERT INTO dbo.t VALUES ('outer'); BEGIN INSERT INTO dbo.t VALUES ('inner'); END; END", "SELECT 1"},
		},
		{
			name:   "an IF with its block",
			script: "IF OBJECT_ID(N'dbo.x') IS NULL\nBEGIN\n  CREATE TABLE dbo.x (id int);\n  INSERT INTO dbo.x VALUES (1);\nEND;\nSELECT 1;",
			want:   []string{"IF OBJECT_ID(N'dbo.x') IS NULL\nBEGIN\n  CREATE TABLE dbo.x (id int);\n  INSERT INTO dbo.x VALUES (1);\nEND", "SELECT 1"},
		},
		{
			name:   "an IF with an ELSE",
			script: "IF 1 = 0 BEGIN INSERT INTO dbo.t VALUES ('then'); END ELSE BEGIN INSERT INTO dbo.t VALUES ('else-1'); INSERT INTO dbo.t VALUES ('else-2'); END;\nSELECT 1;",
			want:   []string{"IF 1 = 0 BEGIN INSERT INTO dbo.t VALUES ('then'); END ELSE BEGIN INSERT INTO dbo.t VALUES ('else-1'); INSERT INTO dbo.t VALUES ('else-2'); END", "SELECT 1"},
		},
		{
			name:   "an IF whose statement is no block",
			script: "IF 1 = 1 INSERT INTO dbo.t VALUES (1); SELECT 1;",
			want:   []string{"IF 1 = 1 INSERT INTO dbo.t VALUES (1)", "SELECT 1"},
		},
		{
			name:   "a TRY block with its CATCH block",
			script: "BEGIN TRY\n  INSERT INTO dbo.t VALUES ('try');\n  SELECT 1 / 0;\nEND TRY\nBEGIN CATCH\n  INSERT INTO dbo.t VALUES ('catch');\nEND CATCH;\nSELECT 1;",
			want:   []string{"BEGIN TRY\n  INSERT INTO dbo.t VALUES ('try');\n  SELECT 1 / 0;\nEND TRY\nBEGIN CATCH\n  INSERT INTO dbo.t VALUES ('catch');\nEND CATCH", "SELECT 1"},
		},
		{
			name:   "a WHILE with its block",
			script: "WHILE (SELECT COUNT(*) FROM dbo.t) < 6 BEGIN INSERT INTO dbo.t VALUES ('z'); END;\nSELECT 1;",
			want:   []string{"WHILE (SELECT COUNT(*) FROM dbo.t) < 6 BEGIN INSERT INTO dbo.t VALUES ('z'); END", "SELECT 1"},
		},
		{
			name:   "a MERGE keeps its semicolon",
			script: "MERGE dbo.t AS t USING (SELECT 1 AS id) AS s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id);\nSELECT 1;",
			want:   []string{"MERGE dbo.t AS t USING (SELECT 1 AS id) AS s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id);", "SELECT 1"},
		},
		{
			name:   "a MERGE that ends the script keeps its semicolon",
			script: "MERGE dbo.t AS t USING (SELECT 1 AS id) AS s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id);\n",
			want:   []string{"MERGE dbo.t AS t USING (SELECT 1 AS id) AS s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id);"},
		},
		{
			name:   "an IF that runs a MERGE keeps its semicolon",
			script: "IF 1 = 1 MERGE dbo.t AS t USING (SELECT 1 AS id) AS s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id);\nSELECT 1;",
			want:   []string{"IF 1 = 1 MERGE dbo.t AS t USING (SELECT 1 AS id) AS s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id);", "SELECT 1"},
		},
		{
			name:   "a stray semicolon between two statements",
			script: "SELECT 1;;\n; SELECT 2;",
			want:   []string{"SELECT 1", "SELECT 2"},
		},
		{
			name:   "a semicolon, END and GO in a string, a name and comments",
			script: "INSERT INTO dbo.t ([semi;END]) VALUES ('[;],END,go'); -- ; END\n/* GO; END */ SELECT 1;\n",
			want:   []string{"INSERT INTO dbo.t ([semi;END]) VALUES ('[;],END,go')", "-- ; END\n/* GO; END */ SELECT 1"},
		},
		{
			name:   "GO ends a batch between two blocks",
			script: "BEGIN INSERT INTO dbo.t VALUES (1); END\nGO\nBEGIN INSERT INTO dbo.t VALUES (2); END\n",
			want:   []string{"BEGIN INSERT INTO dbo.t VALUES (1); END", "BEGIN INSERT INTO dbo.t VALUES (2); END"},
		},
		{
			name:   "GO with a count repeats each piece of its batch",
			script: "BEGIN INSERT INTO dbo.t VALUES (1); END\nSELECT 1\nGO 2\nSELECT 2;\n",
			want:   []string{"BEGIN INSERT INTO dbo.t VALUES (1); END\nSELECT 1", "BEGIN INSERT INTO dbo.t VALUES (1); END\nSELECT 1", "SELECT 2"},
		},
		{
			name:   "GO 0 discards its batch",
			script: "SELECT 1;\nGO 0\nSELECT 2;\n",
			want:   []string{"SELECT 2"},
		},
		{
			name:   "a procedure ends at the END of its body",
			script: "CREATE PROCEDURE dbo.p AS BEGIN SELECT 1; SELECT 2; END;\nIF 1 = 1 BEGIN SELECT 3; END;\n",
			want:   []string{"CREATE PROCEDURE dbo.p AS BEGIN SELECT 1; SELECT 2; END", "IF 1 = 1 BEGIN SELECT 3; END"},
		},
		{
			name:   "CREATE SCHEMA ends at the first semicolon after it",
			script: "CREATE SCHEMA s CREATE TABLE t (id int) GRANT SELECT ON t TO public;\nSELECT 1;\n",
			want:   []string{"CREATE SCHEMA s CREATE TABLE t (id int) GRANT SELECT ON t TO public", "SELECT 1"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := sqlutil.SplitStatementsWithCommentsForDialect(test.script, "sqlserver")

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestSplitStatementsWithCommentsForDialect_SQLServerKeepsADeclarationWithItsReaders
// pins the pieces a batch is sent as from a DECLARE: the piece runs through the
// last statement that reads a variable, table variable or cursor it declares,
// and the statements after that reader are sent one by one again. sqlcmd runs
// each script on SQL Server 2025: cut at the semicolon after the DECLARE, the
// statement that reads the variable fails with Msg 137; kept in the piece of
// the DECLARE, an UPDATE of a column an ALTER TABLE in the same piece adds
// fails with Msg 207, and a second DECLARE of the same name fails with Msg
// 134. A RETURN, a GOTO and a label are cut as any other statement
// (stokaro/ptah#7066).
func TestSplitStatementsWithCommentsForDialect_SQLServerKeepsADeclarationWithItsReaders(t *testing.T) {
	for _, test := range []struct {
		name   string
		script string
		want   []string
	}{
		{
			name:   "a DECLARE keeps the statement that reads it",
			script: "CREATE TABLE dbo.log (msg nvarchar(100));\nDECLARE @m nvarchar(100) = N'declared';\nINSERT INTO dbo.log VALUES (@m);\n",
			want:   []string{"CREATE TABLE dbo.log (msg nvarchar(100))", "DECLARE @m nvarchar(100) = N'declared';\nINSERT INTO dbo.log VALUES (@m)"},
		},
		{
			name:   "the statements after the last reader are cut",
			script: "CREATE TABLE dbo.t (id int);\nDECLARE @n int = 1\nINSERT INTO dbo.t (id) VALUES (@n);\nALTER TABLE dbo.t ADD c int;\nUPDATE dbo.t SET c = 1;\n",
			want:   []string{"CREATE TABLE dbo.t (id int)", "DECLARE @n int = 1\nINSERT INTO dbo.t (id) VALUES (@n)", "ALTER TABLE dbo.t ADD c int", "UPDATE dbo.t SET c = 1"},
		},
		{
			name:   "a failing statement after the last reader is a piece of its own",
			script: "CREATE TABLE dbo.t (id int);\nDECLARE @n int = 1\nINSERT INTO dbo.t (id) VALUES (@n);\nALTER TABLE dbo.t ADD c int;\nINSERT INTO dbo.t2 VALUES (1);\n",
			want:   []string{"CREATE TABLE dbo.t (id int)", "DECLARE @n int = 1\nINSERT INTO dbo.t (id) VALUES (@n)", "ALTER TABLE dbo.t ADD c int", "INSERT INTO dbo.t2 VALUES (1)"},
		},
		{
			name:   "a statement between the DECLARE and its last reader stays in the piece",
			script: "DECLARE @n int = 1;\nSELECT 2;\nSELECT @n;\nSELECT 3;\n",
			want:   []string{"DECLARE @n int = 1;\nSELECT 2;\nSELECT @n", "SELECT 3"},
		},
		{
			name:   "a reader that declares a name read further on extends the piece",
			script: "DECLARE @a int = 1;\nDECLARE @b int = @a;\nSELECT 2;\nSELECT @b;\nSELECT 3;\n",
			want:   []string{"DECLARE @a int = 1;\nDECLARE @b int = @a;\nSELECT 2;\nSELECT @b", "SELECT 3"},
		},
		{
			name:   "a reader read sooner does not shorten the piece",
			script: "DECLARE @a int = 1;\nDECLARE @b int = 2;\nSELECT @b;\nSELECT @a;\nSELECT 3;\n",
			want:   []string{"DECLARE @a int = 1;\nDECLARE @b int = 2;\nSELECT @b;\nSELECT @a", "SELECT 3"},
		},
		{
			name:   "a comma inside parentheses starts no declaration",
			script: "DECLARE @a int = 1;\nDECLARE @b int = COALESCE(NULL, @a);\nSELECT 2;\n",
			want:   []string{"DECLARE @a int = 1;\nDECLARE @b int = COALESCE(NULL, @a)", "SELECT 2"},
		},
		{
			name:   "every name of one DECLARE counts",
			script: "DECLARE @a int = 1, @b int = 2;\nSELECT @b;\nSELECT 3;\n",
			want:   []string{"DECLARE @a int = 1, @b int = 2;\nSELECT @b", "SELECT 3"},
		},
		{
			name: "two blocks that declare the same name are two pieces",
			script: "CREATE TABLE dbo.r (v int);\nBEGIN\n  DECLARE @x int = 1;\n  INSERT INTO dbo.r VALUES (@x);\nEND;\n" +
				"BEGIN\n  DECLARE @x int = 2;\n  INSERT INTO dbo.r VALUES (@x);\nEND;\n",
			want: []string{"CREATE TABLE dbo.r (v int)", "BEGIN\n  DECLARE @x int = 1;\n  INSERT INTO dbo.r VALUES (@x);\nEND",
				"BEGIN\n  DECLARE @x int = 2;\n  INSERT INTO dbo.r VALUES (@x);\nEND"},
		},
		{
			name:   "a name declared again is read from the new declaration",
			script: "BEGIN DECLARE @x int = 1; SELECT @x; END;\nBEGIN DECLARE @x int = 2; END;\nSELECT @x;\n",
			want:   []string{"BEGIN DECLARE @x int = 1; SELECT @x; END", "BEGIN DECLARE @x int = 2; END;\nSELECT @x"},
		},
		{
			name:   "a DECLARE inside a block keeps the statement that reads it",
			script: "BEGIN DECLARE @n int = 1; END;\nINSERT INTO dbo.t VALUES (@n);\nSELECT 1;\n",
			want:   []string{"BEGIN DECLARE @n int = 1; END;\nINSERT INTO dbo.t VALUES (@n)", "SELECT 1"},
		},
		{
			name:   "the condition of an IF reads",
			script: "DECLARE @n int = 1;\nIF @n = 1 PRINT 'one';\nSELECT 2;\n",
			want:   []string{"DECLARE @n int = 1;\nIF @n = 1 PRINT 'one'", "SELECT 2"},
		},
		{
			name:   "a RETURN is cut as any statement",
			script: "CREATE TABLE dbo.t (id int);\nINSERT INTO dbo.t (id) VALUES (1);\nIF COL_LENGTH('dbo.t', 'c') IS NOT NULL RETURN;\nALTER TABLE dbo.t ADD c int;\nUPDATE dbo.t SET c = 0;\n",
			want: []string{"CREATE TABLE dbo.t (id int)", "INSERT INTO dbo.t (id) VALUES (1)", "IF COL_LENGTH('dbo.t', 'c') IS NOT NULL RETURN",
				"ALTER TABLE dbo.t ADD c int", "UPDATE dbo.t SET c = 0"},
		},
		{
			name:   "a stray semicolon after a DECLARE stays in its piece",
			script: "DECLARE @n int = 7;;\nSELECT @n;\n",
			want:   []string{"DECLARE @n int = 7;;\nSELECT @n"},
		},
		{
			name:   "a GO line ends the piece",
			script: "DECLARE @n int = 1;\nSELECT @n;\nGO\nSELECT @n;\nSELECT 3;\n",
			want:   []string{"DECLARE @n int = 1;\nSELECT @n", "SELECT @n", "SELECT 3"},
		},
		{
			name:   "a MERGE at the end keeps its semicolon",
			script: "DECLARE @id int = 1;\nMERGE dbo.t AS t USING (SELECT @id AS id) AS s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id);\n",
			want: []string{"DECLARE @id int = 1;\nMERGE dbo.t AS t USING (SELECT @id AS id) AS s ON t.id = s.id " +
				"WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id);"},
		},
		{
			name:   "a procedure after a DECLARE still opens a piece",
			script: "DECLARE @n int = 1;;\nSET @n = 2;\nCREATE PROCEDURE dbo.p AS BEGIN SELECT 1; END;\nSELECT @n;\n",
			want:   []string{"DECLARE @n int = 1;;\nSET @n = 2", "CREATE PROCEDURE dbo.p AS BEGIN SELECT 1; END", "SELECT @n"},
		},
		{
			name:   "a DECLARE nothing after it reads ends at its semicolon",
			script: "DECLARE @n int = 1;\nSELECT 2;\n",
			want:   []string{"DECLARE @n int = 1", "SELECT 2"},
		},
		{
			name: "a block that reads its own variable is a piece of its own",
			script: "CREATE TABLE dbo.log (msg nvarchar(100));\nBEGIN\n  DECLARE @m nvarchar(100) = N'one';\n  INSERT INTO dbo.log VALUES (@m);\nEND;\n" +
				"INSERT INTO dbo.missing VALUES (1);\n",
			want: []string{"CREATE TABLE dbo.log (msg nvarchar(100))",
				"BEGIN\n  DECLARE @m nvarchar(100) = N'one';\n  INSERT INTO dbo.log VALUES (@m);\nEND", "INSERT INTO dbo.missing VALUES (1)"},
		},
		{
			name:   "a table variable keeps the statements that read it",
			script: "DECLARE @t TABLE (id int, n int);\nINSERT INTO @t VALUES (1, 2);\nSELECT id FROM @t;\nSELECT 3;\n",
			want:   []string{"DECLARE @t TABLE (id int, n int);\nINSERT INTO @t VALUES (1, 2);\nSELECT id FROM @t", "SELECT 3"},
		},
		{
			name:   "a cursor keeps the statements that use it",
			script: "DECLARE c CURSOR FOR SELECT 1;\nOPEN c;\nFETCH NEXT FROM c;\nSELECT 2;\n",
			want:   []string{"DECLARE c CURSOR FOR SELECT 1;\nOPEN c;\nFETCH NEXT FROM c", "SELECT 2"},
		},
		{
			name:   "a cursor closed after another statement",
			script: "DECLARE c CURSOR FOR SELECT 1;\nSELECT 2;\nCLOSE c;\nSELECT 3;\n",
			want:   []string{"DECLARE c CURSOR FOR SELECT 1;\nSELECT 2;\nCLOSE c", "SELECT 3"},
		},
		{
			name:   "a cursor used by CURRENT OF",
			script: "DECLARE c CURSOR FOR SELECT id FROM dbo.t FOR UPDATE;\nOPEN c;\nUPDATE dbo.t SET id = 2 WHERE CURRENT OF c;\nSELECT 2;\n",
			want:   []string{"DECLARE c CURSOR FOR SELECT id FROM dbo.t FOR UPDATE;\nOPEN c;\nUPDATE dbo.t SET id = 2 WHERE CURRENT OF c", "SELECT 2"},
		},
		{
			name:   "a cursor named in brackets",
			script: "DECLARE [c] CURSOR FOR SELECT 1;\nDEALLOCATE c;\nSELECT 2;\n",
			want:   []string{"DECLARE [c] CURSOR FOR SELECT 1;\nDEALLOCATE c", "SELECT 2"},
		},
		{
			name:   "a column that shares a cursor's name reads no cursor",
			script: "DECLARE c CURSOR FOR SELECT 1;\nALTER TABLE dbo.t ADD c int;\nSELECT c FROM dbo.t;\n",
			want:   []string{"DECLARE c CURSOR FOR SELECT 1", "ALTER TABLE dbo.t ADD c int", "SELECT c FROM dbo.t"},
		},
		{
			name:   "a column after the last use of a cursor",
			script: "CREATE TABLE dbo.k (cur int);\nDECLARE cur CURSOR FOR SELECT 1;\nDEALLOCATE cur;\nALTER TABLE dbo.k ADD extra int;\nUPDATE dbo.k SET extra = cur;\n",
			want:   []string{"CREATE TABLE dbo.k (cur int)", "DECLARE cur CURSOR FOR SELECT 1;\nDEALLOCATE cur", "ALTER TABLE dbo.k ADD extra int", "UPDATE dbo.k SET extra = cur"},
		},
		{
			name:   "a parameter an EXEC names is not read",
			script: "DECLARE @id int = 1;\nSELECT @id;\nEXEC dbo.p @id = 2;\n",
			want:   []string{"DECLARE @id int = 1;\nSELECT @id", "EXEC dbo.p @id = 2"},
		},
		{
			name:   "a value an EXEC passes is read",
			script: "DECLARE @id int = 1;\nEXEC dbo.p @id = @id;\nSELECT 2;\n",
			want:   []string{"DECLARE @id int = 1;\nEXEC dbo.p @id = @id", "SELECT 2"},
		},
		{
			name:   "the return status an EXEC stores is read",
			script: "DECLARE @rc int;\nEXEC @rc = dbo.p;\nSELECT 2;\n",
			want:   []string{"DECLARE @rc int;\nEXEC @rc = dbo.p", "SELECT 2"},
		},
		{
			name:   "a system function is no variable",
			script: "DECLARE @rowcount int = 0;\nSELECT @@ROWCOUNT;\n",
			want:   []string{"DECLARE @rowcount int = 0", "SELECT @@ROWCOUNT"},
		},
		{
			name:   "a variable read in another case",
			script: "DECLARE @N int = 1;\nSELECT @n;\n",
			want:   []string{"DECLARE @N int = 1;\nSELECT @n"},
		},
		{
			name:   "a variable named in a string is not read",
			script: "DECLARE @n int = 1;\nSELECT N'@n';\n",
			want:   []string{"DECLARE @n int = 1", "SELECT N'@n'"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := sqlutil.SplitStatementsWithCommentsForDialect(test.script, "sqlserver")

			c.Assert(got, qt.DeepEquals, test.want)
			c.Assert(sqlutil.SplitSourceStatements(test.script, "sqlserver"), qt.HasLen, len(test.want))
		})
	}
}

// TestSplitStatementsWithCommentsForDialect_SQLServerCutsAnUnreadableBatchAtEachSemicolon
// pins the fallback for a batch whose statement boundaries the reader cannot
// find: it is cut at each semicolon outside a routine body, so a statement
// after a stray END is still sent on its own rather than as part of the text
// before it.
func TestSplitStatementsWithCommentsForDialect_SQLServerCutsAnUnreadableBatchAtEachSemicolon(t *testing.T) {
	c := qt.New(t)

	got := sqlutil.SplitStatementsWithCommentsForDialect("SELECT 1; END; SELECT 2;\nGO\nBEGIN SELECT 3; END\n", "sqlserver")

	c.Assert(got, qt.DeepEquals, []string{"SELECT 1", "END", "SELECT 2", "BEGIN SELECT 3; END"})
}

// TestSplitSourceStatements_SQLServerEndsAStatementWhereTheServerDoes pins the
// source text of each statement a T-SQL script is sent as. The migrator pairs
// the two lists by position, to hash each statement and to name the one that
// failed, so every row also holds as many statements as
// [sqlutil.SplitStatementsWithCommentsForDialect] returns for the script. A statement
// with no semicolon after it keeps the rest of its text, as on every dialect.
func TestSplitSourceStatements_SQLServerEndsAStatementWhereTheServerDoes(t *testing.T) {
	for _, test := range []struct {
		name   string
		script string
		want   []sqlutil.SourceStatement
	}{
		{
			name:   "two statements with no semicolon between them",
			script: "CREATE TABLE dbo.a (id int) TRUNCATE TABLE dbo.x\n",
			want: []sqlutil.SourceStatement{
				{Text: "CREATE TABLE dbo.a (id int) TRUNCATE TABLE dbo.x\n"},
			},
		},
		{
			name:   "a statement and a procedure after it with no semicolon",
			script: "CREATE TABLE dbo.t (id int)\nCREATE PROCEDURE dbo.p AS BEGIN SELECT 1; END;\n",
			want: []sqlutil.SourceStatement{
				{Text: "CREATE TABLE dbo.t (id int)"},
				{Text: "CREATE PROCEDURE dbo.p AS BEGIN SELECT 1; END;", Terminated: true},
			},
		},
		{
			name:   "a block and a MERGE",
			script: "BEGIN SELECT 1; END;\nMERGE dbo.t AS t USING (SELECT 1 AS id) AS s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id);\n",
			want: []sqlutil.SourceStatement{
				{Text: "BEGIN SELECT 1; END;", Terminated: true},
				{Text: "MERGE dbo.t AS t USING (SELECT 1 AS id) AS s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id);", Terminated: true},
			},
		},
		{
			name:   "GO lines belong to no statement",
			script: "SELECT 1;\nGO\nSELECT 2;\nGO 2\nSELECT 3;\nGO 0\n",
			want: []sqlutil.SourceStatement{
				{Text: "SELECT 1;", Terminated: true},
				{Text: "SELECT 2;", Terminated: true},
				{Text: "SELECT 2;", Terminated: true},
			},
		},
		{
			name:   "a DECLARE and the statement that reads it are one source",
			script: "SELECT 1;\nDECLARE @n int = 1;\nSELECT @n;\n",
			want: []sqlutil.SourceStatement{
				{Text: "SELECT 1;", Terminated: true},
				{Text: "DECLARE @n int = 1;\nSELECT @n;", Terminated: true},
			},
		},
		{
			name:   "a comment after the last statement stays with it",
			script: "SELECT 1\n-- trailing\n",
			want: []sqlutil.SourceStatement{
				{Text: "SELECT 1\n-- trailing\n"},
			},
		},
		{
			name:   "a declared delimiter is read as the semicolon the text ends in",
			script: "-- atlas:delimiter //\nINSERT INTO dbo.t VALUES (1)\n//\nINSERT INTO dbo.t VALUES (2);\n",
			want: []sqlutil.SourceStatement{
				{Text: "INSERT INTO dbo.t VALUES (1)\n;", Terminated: true, ClientDelimited: true},
				{Text: "INSERT INTO dbo.t VALUES (2);", Terminated: true},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := sqlutil.SplitSourceStatements(test.script, "sqlserver")

			c.Assert(got, qt.DeepEquals, test.want)
			c.Assert(got, qt.HasLen, len(sqlutil.SplitStatementsWithCommentsForDialect(test.script, "sqlserver")))
		})
	}
}
