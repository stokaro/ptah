//go:build integration

package integration_test

import (
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestMigrationsOracleRefusesABlockThatCommitsThroughJoinedLiteralsE2E applies
// a block whose EXECUTE IMMEDIATE runs 'COM' || 'MIT'. The two literals join
// into COMMIT, so the block is read as the statement they spell: it controls
// transaction state, and a tx-mode run is refused before its first statement.
// Read as no statement at all, the block runs, commits the transaction the
// migrator holds, and leaves the table before it behind.
func TestMigrationsOracleRefusesABlockThatCommitsThroughJoinedLiteralsE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_commit.up.sql", "CREATE TABLE before_commit (id NUMBER);\n"+
		"BEGIN EXECUTE IMMEDIATE 'COM' || 'MIT'; END;\n")
	writeRoutineMigration(c, dir, "1700000000_commit.down.sql", "DROP TABLE before_commit;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(up.Stderr, qt.Contains, "controls transaction state")
	c.Assert(oraclePLSQLShapeObjects(c, account.owner), qt.IsNil)
}
