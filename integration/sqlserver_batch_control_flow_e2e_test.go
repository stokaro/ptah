//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// batchControlFlowRule is the lint rule a RETURN or GOTO that Ptah sends apart
// from what it acts on draws (stokaro/ptah#7066).
const batchControlFlowRule = "side-effect/batch-control-flow"

// writeSQLServerMigration writes one up migration holding up, and a down
// migration that does nothing, into a new directory.
func writeSQLServerMigration(c *qt.C, up string) string {
	c.Helper()
	migrations := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(migrations, "1_flow.up.sql"), []byte(up), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(migrations, "1_flow.down.sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)
	return migrations
}

// TestSQLServerMigrationsUpRunsControlFlowInOneBlockE2E applies migrations
// whose RETURN and GOTO sit in one BEGIN ... END block with what they act on,
// the shape side-effect/batch-control-flow advises, and reads the tables back.
// `ptah migrations lint` reports nothing for any of them. The guard RETURN
// fires on a table that has the column, so the ALTER TABLE in its block,
// which would fail on the existing column, is skipped, and the INSERT after
// the block runs.
func TestSQLServerMigrationsUpRunsControlFlowInOneBlockE2E(t *testing.T) {
	tests := []struct {
		name  string
		up    string
		query string
		want  []string
	}{
		{
			name: "a guard RETURN and the statements it guards",
			up: "CREATE TABLE dbo.t (id int, c int);\nINSERT INTO dbo.t VALUES (1, 5);\nBEGIN\n" +
				"  IF COL_LENGTH('dbo.t', 'c') IS NOT NULL RETURN;\n  ALTER TABLE dbo.t ADD c int;\n  EXEC(N'UPDATE dbo.t SET c = 0');\nEND;\n" +
				"INSERT INTO dbo.t VALUES (2, 6);\n",
			query: "SELECT CONCAT(id, N':', c) FROM dbo.t ORDER BY id",
			want:  []string{"1:5", "2:6"},
		},
		{
			name: "a forward GOTO and its label",
			up: "CREATE TABLE dbo.g (v int);\nBEGIN\n  GOTO done;\n  INSERT INTO dbo.g VALUES (1);\n  done:\n" +
				"  INSERT INTO dbo.g VALUES (2);\nEND;\n",
			query: "SELECT CONCAT(v, N'') FROM dbo.g ORDER BY v",
			want:  []string{"2"},
		},
		{
			name: "a label a GOTO returns to",
			up: "CREATE TABLE dbo.g (v int);\nBEGIN\n  again:\n  INSERT INTO dbo.g VALUES (1);\n" +
				"  IF (SELECT COUNT(*) FROM dbo.g) < 3 GOTO again;\nEND;\n",
			query: "SELECT CONCAT(COUNT(*), N'') FROM dbo.g",
			want:  []string{"3"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := sqlServerBatchScratchDatabase(c)
			migrations := writeSQLServerMigration(c, test.up)

			linted := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--migrations-dir", migrations, "--dialect", "sqlserver")
			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", migrations)

			c.Assert(linted.Stdout+linted.Stderr, qt.Not(qt.Contains), batchControlFlowRule)
			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(sqlServerColumnTexts(c, target, test.query), qt.DeepEquals, test.want)
		})
	}
}

// TestSQLServerMigrationsUpSendsControlFlowApartE2E applies the same RETURN
// and GOTO written outside a block, where Ptah sends each statement on its
// own, and reads what the server did. `ptah migrations lint` reports each at
// its line. The guard RETURN skips nothing, so the ALTER TABLE after it fails
// on the existing column; a GOTO whose label is in another statement is
// refused with Msg 133. The migration runs in a transaction, so nothing it did
// stays.
func TestSQLServerMigrationsUpSendsControlFlowApartE2E(t *testing.T) {
	tests := []struct {
		name     string
		up       string
		lintLine string
		failure  string
	}{
		{
			name:     "a guard RETURN",
			up:       "CREATE TABLE dbo.t (id int, c int);\nIF COL_LENGTH('dbo.t', 'c') IS NOT NULL RETURN;\nALTER TABLE dbo.t ADD c int;\n",
			lintLine: "1_flow.up.sql:2 [warning] " + batchControlFlowRule + ": Ptah sends each statement of a SQL Server batch on its own, so this RETURN",
			failure:  "Column names in each table must be unique.",
		},
		{
			name:     "a forward GOTO",
			up:       "CREATE TABLE dbo.t (v int);\nGOTO done;\nINSERT INTO dbo.t VALUES (1);\ndone:\nINSERT INTO dbo.t VALUES (2);\n",
			lintLine: "1_flow.up.sql:2 [warning] " + batchControlFlowRule + ": Ptah sends each statement of a SQL Server batch on its own, so this GOTO",
			failure:  "A GOTO statement references the label 'done' but the label has not been declared. (133)",
		},
		{
			name:     "a label a GOTO returns to",
			up:       "CREATE TABLE dbo.t (v int);\nagain:\nINSERT INTO dbo.t VALUES (1);\nIF (SELECT COUNT(*) FROM dbo.t) < 3 GOTO again;\n",
			lintLine: "1_flow.up.sql:4 [warning] " + batchControlFlowRule + ": Ptah sends each statement of a SQL Server batch on its own, so this GOTO",
			failure:  "A GOTO statement references the label 'again' but the label has not been declared. (133)",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := sqlServerBatchScratchDatabase(c)
			migrations := writeSQLServerMigration(c, test.up)

			linted := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--migrations-dir", migrations, "--dialect", "sqlserver")
			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", migrations)

			c.Assert(linted.Stdout, qt.Contains, filepath.Join(migrations, test.lintLine))
			c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stdout+applied.Stderr, qt.Contains, test.failure)
			c.Assert(sqlServerColumnTexts(c, target, "SELECT name FROM sys.tables WHERE name = N't'"), qt.HasLen, 0)
		})
	}
}
