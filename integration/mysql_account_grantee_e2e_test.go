//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestSchemaApplyMySQLGrantsToAnAccountGranteeE2E applies grants written to
// the role as an account on host %, the form SHOW GRANTS and mysqldump
// write. The server holds both privileges on the role, and the next plan
// finds nothing to change, so the account reads as the role's name.
//
// Without the account form the schema file was refused at parse with
// `expected grantee role: expected identifier, got String`
// (stokaro/ptah#7130).
func TestSchemaApplyMySQLGrantsToAnAccountGranteeE2E(t *testing.T) {
	c := qt.New(t)
	run := newColumnGrantRunIn(c, dbtarget.MySQLAdmin, "acct_g", "DO 0", nil)
	declared := "CREATE TABLE t1 (id INT PRIMARY KEY);\nCREATE ROLE %[1]s;\n" +
		"GRANT SELECT ON t1 TO '%[1]s'@'%%';\nGRANT INSERT ON t1 TO `%[1]s`@`%%`;\n"

	applied := run.apply(c, declared, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(roleGrantLines(c, run.scratch.admin, run.role), qt.DeepEquals, []string{
		"GRANT SELECT, INSERT ON `" + run.database + "`.`t1` TO `" + run.role + "`",
		"GRANT USAGE ON *.* TO `" + run.role + "`",
	})

	again := run.apply(c, declared, "--dry-run")

	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}
