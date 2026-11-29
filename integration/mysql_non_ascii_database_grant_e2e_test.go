//go:build integration

package integration_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
)

// A database whose name carries a non-ASCII letter sends the names of a
// comparison to the server, which says which of them collide. The answer must
// keep the run's database as the one an unqualified name is in: the read
// qualifies a grant with the database, and a declaration written as `ON t1`
// does not. Without it, on MySQL 8.4.13, a declared revoke for a role the
// schema does not declare reported "Schema is synced" and left the privilege
// in place, and a declared grant was planned again on every run
// (stokaro/ptah#6876). Each test reads the privileges back.

// nonASCIIDatabasePrefix names the run's database with a letter beyond ASCII.
const nonASCIIDatabasePrefix = "grant_é"

// A declared revoke takes the privilege the role holds on a table of the run's
// database, and the next plan finds nothing to change.
func TestSchemaApplyMySQLFamilyNonASCIIDatabaseRevokeE2E(t *testing.T) {
	const declared = "CREATE TABLE t1 (id INT PRIMARY KEY);\nREVOKE SELECT ON t1 FROM %[1]s;\n"
	for _, server := range slices.Concat(exactScopeServers, foldedScopeServers) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			run := newColumnGrantRunIn(c, server.server, nonASCIIDatabasePrefix, "CREATE TABLE t1 (id INT PRIMARY KEY);\n",
				[]string{"GRANT SELECT ON `%[1]s`.t1 TO %[2]s"})
			c.Assert(run.privileges(c), qt.DeepEquals, []string{"table t1 SELECT NO"})

			applied := run.apply(c, declared, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stdout, qt.Contains, "REVOKE SELECT ON `"+run.database+"`.`t1` FROM `"+run.role+"`")
			c.Assert(run.privileges(c), qt.IsNil)
			again := run.apply(c, declared, "--dry-run")
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}

// A declared grant gives the role the privilege once, and the next plan finds
// nothing to change.
func TestSchemaApplyMySQLFamilyNonASCIIDatabaseGrantE2E(t *testing.T) {
	const declared = "CREATE TABLE t1 (id INT PRIMARY KEY);\nGRANT INSERT ON t1 TO %[1]s;\n"
	for _, server := range slices.Concat(exactScopeServers, foldedScopeServers) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			run := newColumnGrantRunIn(c, server.server, nonASCIIDatabasePrefix, "CREATE TABLE t1 (id INT PRIMARY KEY);\n", nil)

			applied := run.apply(c, declared, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(run.privileges(c), qt.DeepEquals, []string{"table t1 INSERT NO"})
			again := run.apply(c, declared, "--dry-run")
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}
