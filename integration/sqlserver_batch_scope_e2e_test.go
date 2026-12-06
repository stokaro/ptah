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

// TestSQLServerMigrationsUpKeepsABatchScopeE2E runs migrations with `ptah
// migrations up` whose statements need the rest of their batch, and reads the
// table back. sqlcmd runs each body as one batch: the variable a DECLARE sets
// is in scope for the INSERT after it, so the row holds the declared text, and
// a RETURN ends the batch, so the INSERT after it does not run. A GO line ends
// the batch, so the INSERT after it runs.
func TestSQLServerMigrationsUpKeepsABatchScopeE2E(t *testing.T) {
	c := qt.New(t)
	target := sqlServerBatchScratchDatabase(c)
	migrations := c.TempDir()
	bodies := map[string]string{
		"1_declare.up.sql": "CREATE TABLE dbo.log (msg nvarchar(100));\nDECLARE @m nvarchar(100) = N'declared';\nINSERT INTO dbo.log VALUES (@m);\n",
		"2_return.up.sql": "CREATE TABLE dbo.skipped (msg nvarchar(100));\nIF 1 = 1 RETURN;\nINSERT INTO dbo.skipped VALUES (N'after-return');\n" +
			"GO\nINSERT INTO dbo.log VALUES (N'after-go');\n",
	}
	for name, body := range bodies {
		c.Assert(os.WriteFile(filepath.Join(migrations, name), []byte(body), 0o600), qt.IsNil)
	}
	for _, name := range []string{"1_declare.down.sql", "2_return.down.sql"} {
		c.Assert(os.WriteFile(filepath.Join(migrations, name), []byte("SELECT 1;\n"), 0o600), qt.IsNil)
	}

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", migrations)

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(sqlServerColumnTexts(c, target, "SELECT msg FROM dbo.log ORDER BY msg"), qt.DeepEquals, []string{"after-go", "declared"})
	c.Assert(sqlServerColumnTexts(c, target, "SELECT msg FROM dbo.skipped"), qt.DeepEquals, []string{})
}

// TestSQLServerMigrationsUpNamesAFailureInABatchScopeE2E runs a migration
// whose INSERT after a DECLARE fails, and reads what `ptah migrations up`
// reports. The DECLARE and the statements after it are sent as one piece, so
// the failure quotes that whole piece, and the migration applies nothing: the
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
	c.Assert(sqlServerColumnTexts(c, target, "SELECT name FROM sys.tables WHERE name = N'log'"), qt.DeepEquals, []string{})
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
