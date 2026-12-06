//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// sqlServerRoleHistory writes a migration history whose first migration
// creates a table and the role rb_reader and grants it SELECT, and whose second
// creates the role rb_writer and grants it INSERT. Rolling back the second
// leaves rb_reader on the shadow database, which the cleanup after the
// verification has to drop.
func sqlServerRoleHistory(c *qt.C) string {
	c.Helper()
	dir := c.TempDir()
	for name, body := range map[string]string{
		"0001_init.up.sql":     "CREATE TABLE dbo.t (id INT PRIMARY KEY);\nGO\nCREATE ROLE rb_reader;\nGO\nGRANT SELECT ON dbo.t TO rb_reader;\nGO\n",
		"0001_init.down.sql":   "DROP ROLE rb_reader;\nGO\nDROP TABLE dbo.t;\nGO\n",
		"0002_writer.up.sql":   "CREATE ROLE rb_writer;\nGO\nGRANT INSERT ON dbo.t TO rb_writer;\nGO\n",
		"0002_writer.down.sql": "DROP ROLE rb_writer;\nGO\n",
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
	}
	return dir
}

// TestMigrationsDownVerifiesARoleHistoryOnSQLServerE2E rolls back a migration
// that creates a database role, verified on a shadow database. The replay
// creates both roles there, and the cleanup after it drops the role the
// rollback left, since the claim of the shadow database did not find it. The
// target holds the first role and not the second, and the shadow database is
// empty again.
func TestMigrationsDownVerifiesARoleHistoryOnSQLServerE2E(t *testing.T) {
	c := qt.New(t)
	target, shadow := sqlServerRoleScratchDatabase(c), sqlServerRoleScratchDatabase(c)
	history := sqlServerRoleHistory(c)
	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", history)
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))

	down := clirun.Run(c, clirun.Ptah, clirun.Options{},
		"migrations", "down", "--db-url", target, "--shadow-db", shadow, "--migrations-dir", history, "--target", "1", "--confirm")

	c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", down.Stdout, down.Stderr))
	c.Assert(heldColumns(c, target, sqlServerHeldRoles), qt.Equals, "rb_reader")
	c.Assert(heldColumns(c, shadow, sqlServerHeldRoles), qt.Equals, "")
	c.Assert(heldColumns(c, shadow, sqlServerHeldTables), qt.Equals, "")
}

// TestMigrationsDownRefusesAShadowHoldingARoleOnSQLServerE2E is the control: a
// role the shadow database held before the run is not the run's, so the
// cleanup refuses the database, the role stays there, and the target is not
// rolled back. The refusal comes from the reset that follows the claim, before
// the replay, so the shadow database keeps only the role it held. A refusal
// after the replay rolls the cleanup back and leaves the replay's table and
// roles there, and the next run refuses the database as not clean.
func TestMigrationsDownRefusesAShadowHoldingARoleOnSQLServerE2E(t *testing.T) {
	c := qt.New(t)
	target, shadow := sqlServerRoleScratchDatabase(c), sqlServerRoleScratchDatabase(c)
	history := sqlServerRoleHistory(c)
	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", history)
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	_, err := connectDevDialect(c, shadow).ExecContext(c.Context(), "CREATE ROLE [PREEXISTING]")
	c.Assert(err, qt.IsNil)

	down := clirun.Run(c, clirun.Ptah, clirun.Options{},
		"migrations", "down", "--db-url", target, "--shadow-db", shadow, "--migrations-dir", history, "--target", "1", "--confirm")

	c.Assert(down.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", down.Stdout, down.Stderr))
	c.Assert(down.Stderr, qt.Contains, "empty the database before the replay: sqlserver: "+
		"refusing to clean database realm with unsupported database-scoped database principal [PREEXISTING] (DATABASE_ROLE)")
	c.Assert(heldColumns(c, target, sqlServerHeldRoles), qt.Equals, "rb_reader,rb_writer")
	c.Assert(heldColumns(c, shadow, sqlServerHeldRoles), qt.Equals, "PREEXISTING")
	c.Assert(heldColumns(c, shadow, sqlServerHeldTables), qt.Equals, "")
}
