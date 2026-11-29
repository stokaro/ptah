//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// TestMySQLRoleRowInAnotherCaseUnderPartialRevokesReachE2E grants a role
// SELECT on its database spelled in upper case. Under partial_revokes a
// role's row on a name holding `_` reaches a database it equals without case,
// while an account's row does not: measured on MySQL 8.4.13 and 26.10.0 with
// lower_case_table_names=0, and here by a session of each. The database the
// test creates holds `_`, as every database [mysqlFamilyServer.database] names
// does. `schema security` reports the role's read reach.
func TestMySQLRoleRowInAnotherCaseUnderPartialRevokesReachE2E(t *testing.T) {
	c := qt.New(t)
	server := newMySQLFamilyServer(c, dbtarget.MySQLAdmin)
	withPartialRevokes(c, server)
	database := server.database(c, "case_reach")
	suffix := fmt.Sprintf("_%d", time.Now().UnixNano()%1_000_000_000_000)
	role := granteeIdentifier("pwc" + suffix)
	c.Cleanup(func() {
		_, err := server.admin.ExecContext(context.Background(), "DROP ROLE IF EXISTS "+role)
		c.Check(err, qt.IsNil)
	})
	upper := "SELECT ON " + granteeIdentifier(strings.ToUpper(database)) + ".*"
	partialRevokeExec(c, server, append(partialRevokeTableStatements(database), "CREATE ROLE "+role, "GRANT "+upper+" TO "+role))

	lines := publicFindingLines(c, server.url("mysql", database), suffix)

	c.Assert(loginReads(c, server, database, "pwl"+suffix, []string{role}), qt.Equals, 3)
	c.Assert(loginReads(c, server, database, "pwd"+suffix, []string{upper}), qt.Equals, 0)
	c.Assert(lines, qt.DeepEquals, []string{
		"ROL04 info pwc",
		"roles/read-reach error pwc 3/3 through=[]",
	})
}

// TestSchemaApplyMySQLRevokeUnderARoleRowInAnotherCaseE2E revokes SELECT on a
// table from a role that also holds SELECT on the table's database spelled in
// upper case. Under partial_revokes that row reaches the database for the
// role, so the revoke takes the grant on the table and the role still reads
// it: measured on MySQL 8.4.13 and 26.10.0. The apply is refused before it
// runs, naming the row.
func TestSchemaApplyMySQLRevokeUnderARoleRowInAnotherCaseE2E(t *testing.T) {
	c := qt.New(t)
	server := newMySQLFamilyServer(c, dbtarget.MySQLAdmin)
	withPartialRevokes(c, server)
	database := server.database(c, "case_cover")
	suffix := fmt.Sprintf("_%d", time.Now().UnixNano()%1_000_000_000_000)
	role := granteeIdentifier("pcc" + suffix)
	c.Cleanup(func() {
		_, err := server.admin.ExecContext(context.Background(), "DROP ROLE IF EXISTS "+role)
		c.Check(err, qt.IsNil)
	})
	upper := granteeIdentifier(strings.ToUpper(database))
	partialRevokeExec(c, server, append(partialRevokeTableStatements(database),
		"CREATE ROLE "+role,
		"GRANT SELECT ON "+upper+".* TO "+role,
		"GRANT SELECT ON "+granteeIdentifier(database)+".a TO "+role,
	))
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte("CREATE TABLE a (id int PRIMARY KEY);\nCREATE TABLE b (id int PRIMARY KEY);\n"+
		"CREATE TABLE c (id int PRIMARY KEY);\nREVOKE SELECT ON a FROM "+role+";\n"), 0o600), qt.IsNil)

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
		"schema", "apply", "--db-url", server.url("mysql", database), "--schema-file", schema, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stderr, qt.Contains, "holds SELECT ON "+upper+".*, which covers table a")
	c.Assert(loginReads(c, server, database, "pcl"+suffix, []string{role}), qt.Equals, 3)
}

// partialRevokeLoweredRun is a database whose name holds letter, a role
// holding SELECT on table a of it and on the database spelled in upper case
// with letter replaced by upper, and the apply of a schema that revokes the
// grant on a. Every name holds `_`, so under partial_revokes the role's row
// reaches the database where the server's lowering makes the two one name
// ([mysqlgrants.Options.RoleRowReaches]). The database name is ASCII, and only
// the role's row holds a letter past it.
type partialRevokeLoweredRun struct {
	server   mysqlFamilyServer
	database string
	row      string
	suffix   string
	applied  clirun.Result
}

// newPartialRevokeLoweredRun creates the run's database, tables and role, and
// applies the revoke.
func newPartialRevokeLoweredRun(c *qt.C, prefix, letter, upper string) partialRevokeLoweredRun {
	c.Helper()
	server := newMySQLFamilyServer(c, dbtarget.MySQLAdmin)
	withPartialRevokes(c, server)
	run := partialRevokeLoweredRun{server: server, database: server.database(c, prefix)}
	run.suffix = fmt.Sprintf("_%d", time.Now().UnixNano()%1_000_000_000_000)
	role := granteeIdentifier("plr" + run.suffix)
	c.Cleanup(func() {
		_, err := server.admin.ExecContext(context.Background(), "DROP ROLE IF EXISTS "+role)
		c.Check(err, qt.IsNil)
	})
	run.row = granteeIdentifier(strings.ReplaceAll(strings.ToUpper(run.database), strings.ToUpper(letter), upper))
	partialRevokeExec(c, server, append(partialRevokeTableStatements(run.database),
		"CREATE ROLE "+role,
		"GRANT SELECT ON "+run.row+".* TO "+role,
		"GRANT SELECT ON "+granteeIdentifier(run.database)+".a TO "+role,
	))
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte("CREATE TABLE a (id int PRIMARY KEY);\nCREATE TABLE b (id int PRIMARY KEY);\n"+
		"CREATE TABLE c (id int PRIMARY KEY);\nREVOKE SELECT ON a FROM "+role+";\n"), 0o600), qt.IsNil)
	run.applied = clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
		"schema", "apply", "--db-url", server.url("mysql", run.database), "--schema-file", schema, "--auto-approve")
	return run
}

// A role's row on the database with s spelled ſ (U+017F) does not reach it,
// since the server does not lower ſ to s although Go folds the two: the revoke
// on a runs, and a member of the role reads no table. Measured on MySQL 8.4.13
// and 26.10.0.
func TestSchemaApplyMySQLRevokeBesideARoleRowTheServerDoesNotLowerE2E(t *testing.T) {
	c := qt.New(t)

	run := newPartialRevokeLoweredRun(c, "plr_s", "s", "ſ")

	c.Assert(run.applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.applied.Stdout, run.applied.Stderr))
	c.Assert(loginReads(c, run.server, run.database, "plm"+run.suffix, []string{granteeIdentifier("plr" + run.suffix)}), qt.Equals, 0,
		qt.Commentf("stdout:\n%s", run.applied.Stdout))
}

// A role's row on the database with i spelled İ reaches it, since the server
// lowers İ to i although Go does not fold the two: the apply is refused before
// it runs, naming the row, and a member of the role reads every table.
// Measured on MySQL 8.4.13 and 26.10.0.
func TestSchemaApplyMySQLRevokeUnderARoleRowTheServerLowersE2E(t *testing.T) {
	c := qt.New(t)

	run := newPartialRevokeLoweredRun(c, "plr_i", "i", "İ")

	c.Assert(run.applied.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.applied.Stdout, run.applied.Stderr))
	c.Assert(run.applied.Stderr, qt.Contains, "holds SELECT ON "+run.row+".*, which covers table a")
	c.Assert(loginReads(c, run.server, run.database, "plm"+run.suffix, []string{granteeIdentifier("plr" + run.suffix)}), qt.Equals, 3)
}
