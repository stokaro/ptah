//go:build integration

package integration_test

import (
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyOraclePairsAServerNamedColumnCheckE2E creates, outside
// Ptah, a table whose CHECK is written on its column, so Oracle names it
// SYS_C followed by a number, and plans the schema file that declares the
// same table. The declared CHECK takes the derived name t1_v_check; paired
// by that name, every plan added t1_v_check and dropped the server's CHECK.
// Paired by column and condition, as the table-level CHECK beside it is,
// nothing is planned.
func TestSchemaApplyOraclePairsAServerNamedColumnCheckE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccount(c)
	dir := c.TempDir()
	const table = "CREATE TABLE plu_cc (id NUMBER PRIMARY KEY, v NUMBER CHECK (v > 0), a NUMBER, b NUMBER, CHECK (a < b));\n"
	writeRoutineMigration(c, dir, "1700000000_table.up.sql", table)
	writeRoutineMigration(c, dir, "1700000000_table.down.sql", "DROP TABLE plu_cc;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(oracleTexts(c, account.owner, "SELECT COUNT(*) FROM user_constraints "+
		"WHERE table_name = 'PLU_CC' AND constraint_type = 'C' AND generated = 'GENERATED NAME'"), qt.DeepEquals, []string{"2"})
	file := writeDeclaredSchemaFile(c, "schema.sql", table)

	planned := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", file, "--dry-run")

	c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
	c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}
