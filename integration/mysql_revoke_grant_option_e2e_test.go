//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// A MySQL-family schema file may take the grant option in MySQL's own
// spelling, REVOKE GRANT OPTION ON t FROM r. The apply takes the option of
// every privilege the file grants on t and leaves the privileges held, and the
// next plan finds nothing to change. The role held both privileges with the
// option before the apply; each test reads them back.
func TestSchemaApplyMySQLFamilyRevokeGrantOptionE2E(t *testing.T) {
	const declared = "CREATE TABLE t1 (id INT PRIMARY KEY, name VARCHAR(50) NOT NULL, secret VARCHAR(50));\n" +
		"CREATE VIEW v1 AS SELECT id, name FROM t1;\n" +
		"CREATE ROLE %[1]s;\n" +
		"GRANT SELECT, INSERT ON t1 TO %[1]s WITH GRANT OPTION;\n" +
		"REVOKE GRANT OPTION ON t1 FROM %[1]s;\n"
	for _, engine := range mysqlServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			run := newColumnGrantRun(c, engine.admin, []string{"GRANT SELECT, INSERT ON `%[1]s`.t1 TO %[2]s WITH GRANT OPTION"})
			c.Assert(run.privileges(c), qt.DeepEquals, []string{"table t1 INSERT YES", "table t1 SELECT YES"})

			applied := run.apply(c, declared, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(run.privileges(c), qt.DeepEquals, []string{"table t1 INSERT NO", "table t1 SELECT NO"})
			again := run.apply(c, declared, "--dry-run")
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}
