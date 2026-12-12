//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestMigrationsUpAppliesASQLServerConstraintAddedBack_HappyPath generates the
// migration that widens a from int to bigint under ck_ab CHECK (a < b). The
// plan drops the CHECK, alters the column and adds the CHECK back under its
// name, so the table holds it after the migration as before, and migrations
// up applies the file without --allow-destructive. A file that only drops
// ck_ab is still refused without the flag (stokaro/ptah#7379).
func TestMigrationsUpAppliesASQLServerConstraintAddedBack_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL, b int NULL, CONSTRAINT ck_ab CHECK (n < b))")
	dir := c.TempDir()
	generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", database,
		"--schema-file", sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int PRIMARY KEY, n bigint NULL, b int NULL, CONSTRAINT ck_ab CHECK (n < b));\n"),
		"--migrations-dir", dir)
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))

	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "bigint")
	c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"ck_ab 0 0"})
}

// TestMigrationsUpRefusesASQLServerConstraintDropNotAddedBack_FailurePath
// applies a migration that drops ck_ab and adds nothing back. The gate still
// refuses it without --allow-destructive, and the CHECK stays, which is the
// control for the add-back pairing above (stokaro/ptah#7379).
func TestMigrationsUpRefusesASQLServerConstraintDropNotAddedBack_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int PRIMARY KEY, a int NULL, b int NULL, CONSTRAINT ck_ab CHECK (a < b))")
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_drop.up.sql"), []byte("ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_drop.down.sql"), []byte("ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_ab] CHECK ([a] < [b]);\n"), 0o600), qt.IsNil)

	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", up.Stdout))
	c.Assert(up.Stdout+up.Stderr, qt.Contains, "integrity/drop-untyped-constraint")
	c.Assert(sqlServerCheckRows(c, database), qt.DeepEquals, []string{"0 0 0 ([a]<[b])"})
}
