//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// sqlServerDeclarationScripts are migrations that DECLARE a variable or a
// cursor a later statement reads, each with a query that reads the result
// back and the rows it returns. Ptah sends a DECLARE and the statements
// through its last reader as one batch, and each statement after that reader
// as a batch of its own. In one batch with the ALTER TABLE before it, the
// UPDATE fails with Msg 207, since the server compiles it before the column
// exists, and the second block fails with Msg 134, since a variable is
// declared once per batch. A RETURN is cut as any statement
// (stokaro/ptah#7066): here it does not fire, and the ALTER TABLE and the
// UPDATE after it run in batches of their own.
var sqlServerDeclarationScripts = []struct {
	name  string
	up    string
	query string
	want  []string
}{
	{
		name:  "a DECLARE and the INSERT that reads it",
		up:    "CREATE TABLE dbo.log (msg nvarchar(100));\nDECLARE @m nvarchar(100) = N'declared';\nINSERT INTO dbo.log VALUES (@m);\n",
		query: "SELECT msg FROM dbo.log",
		want:  []string{"declared"},
	},
	{
		name:  "an ALTER TABLE and an UPDATE after the last reader",
		up:    "CREATE TABLE dbo.t (id int);\nDECLARE @n int = 1\nINSERT INTO dbo.t (id) VALUES (@n);\nALTER TABLE dbo.t ADD c int;\nUPDATE dbo.t SET c = 1;\n",
		query: "SELECT CONCAT(id, N':', c) FROM dbo.t",
		want:  []string{"1:1"},
	},
	{
		name: "two blocks that declare the same variable",
		up: "CREATE TABLE dbo.r (v int);\nBEGIN\n  DECLARE @x int = 1;\n  INSERT INTO dbo.r VALUES (@x);\nEND;\n" +
			"BEGIN\n  DECLARE @x int = 2;\n  INSERT INTO dbo.r VALUES (@x);\nEND;\n",
		query: "SELECT CONCAT(v, N'') FROM dbo.r ORDER BY v",
		want:  []string{"1", "2"},
	},
	{
		name:  "a guard RETURN before an ALTER TABLE and an UPDATE",
		up:    "CREATE TABLE dbo.t (id int);\nINSERT INTO dbo.t (id) VALUES (1);\nIF COL_LENGTH('dbo.t', 'c') IS NOT NULL RETURN;\nALTER TABLE dbo.t ADD c int;\nUPDATE dbo.t SET c = 0;\n",
		query: "SELECT CONCAT(id, N':', c) FROM dbo.t",
		want:  []string{"1:0"},
	},
	{
		name:  "a column that shares a cursor's name after the cursor's last use",
		up:    "CREATE TABLE dbo.k (cur int);\nDECLARE cur CURSOR FOR SELECT 1;\nDEALLOCATE cur;\nALTER TABLE dbo.k ADD extra int;\nUPDATE dbo.k SET extra = cur;\n",
		query: "SELECT name FROM sys.columns WHERE object_id = OBJECT_ID(N'dbo.k') ORDER BY column_id",
		want:  []string{"cur", "extra"},
	},
}

// TestSQLServerMigrationsUpKeepsADeclarationWithItsReadersE2E applies each
// script with `ptah migrations up` and reads the result back.
func TestSQLServerMigrationsUpKeepsADeclarationWithItsReadersE2E(t *testing.T) {
	for _, test := range sqlServerDeclarationScripts {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := sqlServerBatchScratchDatabase(c)
			migrations := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(migrations, "1_declare.up.sql"), []byte(test.up), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(migrations, "1_declare.down.sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", migrations)

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(sqlServerColumnTexts(c, target, test.query), qt.DeepEquals, test.want)
		})
	}
}

// TestSQLServerMigrationsUpResumesAfterTheLastReaderE2E fails a migration no
// transaction wraps in the statement after the last reader of a DECLARE,
// creates the table it lacked, and resumes it with --allow-dirty. The failed
// statement is a piece of its own, so the resumed run sends it alone: the
// INSERT and the ALTER TABLE before it run once.
func TestSQLServerMigrationsUpResumesAfterTheLastReaderE2E(t *testing.T) {
	c := qt.New(t)
	target := sqlServerBatchScratchDatabase(c)
	migrations := c.TempDir()
	body := "CREATE TABLE dbo.t (id int);\nDECLARE @n int = 1\nINSERT INTO dbo.t (id) VALUES (@n);\nALTER TABLE dbo.t ADD c int;\nINSERT INTO dbo.t2 VALUES (1);\n"
	c.Assert(os.WriteFile(filepath.Join(migrations, "1_resume.up.sql"), []byte(body), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(migrations, "1_resume.down.sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)
	failed := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", migrations, "--tx-mode", "none")
	c.Assert(failed.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", failed.Stdout, failed.Stderr))
	c.Assert(failed.Stdout+failed.Stderr, qt.Contains, "SQL: INSERT INTO dbo.t2 VALUES (1)\n")
	sqlServerExecAll(c, target, "CREATE TABLE dbo.t2 (id int)")

	resumed := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", migrations, "--tx-mode", "none", "--allow-dirty")

	c.Assert(resumed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", resumed.Stdout, resumed.Stderr))
	c.Assert(sqlServerColumnTexts(c, target, "SELECT CONCAT(id, N':', c) FROM dbo.t"), qt.DeepEquals, []string{"1:"})
	c.Assert(sqlServerColumnTexts(c, target, "SELECT CONCAT(id, N'') FROM dbo.t2"), qt.DeepEquals, []string{"1"})
}

// TestSQLServerMigrationsUpNamesAFailureInABatchScopeE2E runs a migration
// whose INSERT after a DECLARE fails, and reads what `ptah migrations up`
// reports. The DECLARE and the statements that read it are sent as one piece,
// so the failure quotes that whole piece, and the migration applies nothing: the
// table the first statement created is rolled back with the rest.
func TestSQLServerMigrationsUpNamesAFailureInABatchScopeE2E(t *testing.T) {
	c := qt.New(t)
	target := sqlServerBatchScratchDatabase(c)
	migrations := c.TempDir()
	body := "CREATE TABLE dbo.log (id int PRIMARY KEY);\nDECLARE @id int = 1;\nINSERT INTO dbo.log VALUES (@id);\nINSERT INTO dbo.log VALUES (@id);\n"
	c.Assert(os.WriteFile(filepath.Join(migrations, "1_fail.up.sql"), []byte(body), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(migrations, "1_fail.down.sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", migrations)

	c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stdout+applied.Stderr, qt.Contains, "Violation of PRIMARY KEY constraint")
	c.Assert(applied.Stdout+applied.Stderr, qt.Contains,
		"SQL: DECLARE @id int = 1;\nINSERT INTO dbo.log VALUES (@id);\nINSERT INTO dbo.log VALUES (@id)\n")
	c.Assert(sqlServerColumnTexts(c, target, "SELECT name FROM sys.tables WHERE name = N'log'"), qt.HasLen, 0)
}

// sqlServerColumnTexts runs query on the database rawURL names and returns
// the first column of each row as text.
func sqlServerColumnTexts(c *qt.C, rawURL, query string) []string {
	c.Helper()
	db, err := sql.Open("sqlserver", rawURL)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	rows, err := db.QueryContext(c.Context(), query)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	texts := make([]string, 0)
	for rows.Next() {
		var text string
		c.Assert(rows.Scan(&text), qt.IsNil)
		texts = append(texts, text)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return texts
}
