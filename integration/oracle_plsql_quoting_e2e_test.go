//go:build integration

package integration_test

import (
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestMigrationsOracleAlternativeQuotedLiteralE2E applies an INSERT whose
// q'...' literals hold a semicolon and an apostrophe, followed by a table.
// Read as a name and a string, the literal was cut at the semicolon and its
// apostrophe opened a string that took the rest of the file. Applied as Oracle
// reads it, each row holds the literal's text and the table after it exists.
func TestMigrationsOracleAlternativeQuotedLiteralE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_quoting.up.sql", `CREATE TABLE plu_notes (n NUMBER, body VARCHAR2(100));
INSERT INTO plu_notes (n, body) VALUES (1, q'[it's END; x]');
INSERT INTO plu_notes (n, body) VALUES (2, nq'#a; b'#');
CREATE TABLE after_notes (id NUMBER);
`)
	writeRoutineMigration(c, dir, "1700000000_quoting.down.sql", "DROP TABLE plu_notes;\nDROP TABLE after_notes;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: environmentWithoutPtahVariables()}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(oracleTexts(c, account.owner, "SELECT body FROM plu_notes ORDER BY n"), qt.DeepEquals, []string{"it's END; x", "a; b'"})
	c.Assert(oraclePLSQLShapeObjects(c, account.owner), qt.DeepEquals, []string{"AFTER_NOTES TABLE VALID", "PLU_NOTES TABLE VALID"})
}
