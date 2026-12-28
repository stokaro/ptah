//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/sqlident"
)

// anotherDatabaseGrants declares, in the database {app}, the table t and the
// role {role} that holds SELECT on the database {other} and does not hold
// INSERT there.
const anotherDatabaseGrants = `CREATE ROLE {role};
CREATE TABLE {app}.t (id int PRIMARY KEY);
CREATE TABLE {other}.o (id int PRIMARY KEY);
GRANT SELECT ON {other}.* TO {role};
REVOKE INSERT ON {other}.* FROM {role};
`

// anotherDatabaseRun is a role that holds INSERT on the database other, and
// the database app a run is applied to.
type anotherDatabaseRun struct {
	scratch    mysqlScratch
	app, other string
	appURL     string
	role       string
	file       string
}

func newAnotherDatabaseRun(c *qt.C, scratch mysqlScratch, declared string) anotherDatabaseRun {
	c.Helper()
	other, _ := scratch.builtAs(c, "gother", "CREATE TABLE o (id int PRIMARY KEY);")
	app, appURL := scratch.builtAs(c, "gapp", "CREATE TABLE t (id int PRIMARY KEY);")
	role := uniqueRole("grother")
	_, err := scratch.admin.ExecContext(c.Context(), "CREATE ROLE "+role)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, err := scratch.admin.ExecContext(context.Background(), "DROP ROLE IF EXISTS "+role)
		c.Check(err, qt.IsNil)
	})
	_, err = scratch.admin.ExecContext(c.Context(), fmt.Sprintf("GRANT INSERT ON %s.* TO %s", sqlident.Quote("mysql", other), role))
	c.Assert(err, qt.IsNil)
	places := strings.NewReplacer("{app}", app, "{other}", other, "{role}", role)
	return anotherDatabaseRun{
		scratch: scratch, app: app, other: other, appURL: appURL, role: role,
		file: writeDeclaredSchemaFile(c, "schema.sql", places.Replace(declared)),
	}
}

// otherPrivileges answers the privileges the role holds on the database other,
// in name order and separated by a space. A MySQL role is the account on host
// %, and MariaDB lists a role with an empty host.
func (r anotherDatabaseRun) otherPrivileges(c *qt.C, stored string) string {
	c.Helper()
	var privileges string
	c.Assert(r.scratch.admin.QueryRowContext(c.Context(),
		"SELECT COALESCE(GROUP_CONCAT(PRIVILEGE_TYPE ORDER BY PRIVILEGE_TYPE SEPARATOR ' '), '') "+
			"FROM information_schema.SCHEMA_PRIVILEGES WHERE TABLE_SCHEMA = ? "+
			"AND GRANTEE IN (CONCAT('''', ?, '''@''%'''), CONCAT('''', ?, '''@'''''))",
		stored, r.role, r.role,
	).Scan(&privileges), qt.IsNil)
	return privileges
}

// TestSchemaApplyRefusesAGrantOnAnotherDatabaseE2E applies, over a URL naming
// the database app, a declaration that grants and revokes a privilege on
// another database. A read of app reads no grant on other, so the grant was
// planned again on every run and the revoke read as satisfied and was never
// planned; the run is refused before it plans, and the role keeps what it
// held. The tables of other are left out of the file so that the grants alone
// reach the refusal.
func TestSchemaApplyRefusesAGrantOnAnotherDatabaseE2E(t *testing.T) {
	for _, engine := range mysqlServerEngines {
		for _, test := range []struct {
			name, declared, want string
		}{
			{
				name:     "a grant",
				declared: "CREATE ROLE {role};\nCREATE TABLE t (id int PRIMARY KEY);\nGRANT SELECT ON {other}.* TO {role};\n",
				want:     `grant on "{other}.*" is in database "{other}", but the target URL is limited to database "{app}"`,
			},
			{
				name:     "a revoke",
				declared: "CREATE ROLE {role};\nCREATE TABLE t (id int PRIMARY KEY);\nREVOKE INSERT ON {other}.* FROM {role};\n",
				want:     `revoke on "{other}.*" is in database "{other}", but the target URL is limited to database "{app}"`,
			},
		} {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				run := newAnotherDatabaseRun(c, newMySQLFamilyScratch(c, engine.admin), test.declared)

				applied := runPtahIn(c, "schema", "apply", "--db-url", run.appURL, "--schema-file", run.file, "--auto-approve")

				c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, historyComment(applied))
				c.Assert(applied.Stderr, qt.Contains,
					strings.NewReplacer("{app}", run.app, "{other}", run.other).Replace(test.want), historyComment(applied))
				c.Assert(run.otherPrivileges(c, run.other), qt.Equals, "INSERT")
			})
		}
	}
}

// TestSchemaApplyConvergesOnAGrantOnAnotherDatabaseE2E is the control: over a
// URL naming the whole server, with both databases selected, the read reads
// the grants on each, so the apply grants SELECT on other and revokes INSERT
// there, and the plan that follows is empty.
func TestSchemaApplyConvergesOnAGrantOnAnotherDatabaseE2E(t *testing.T) {
	for _, engine := range mysqlServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			run := newAnotherDatabaseRun(c, newMySQLFamilyScratch(c, engine.admin), anotherDatabaseGrants)
			server, err := atlasurl.WithDatabaseName(run.scratch.adminURL, "")
			c.Assert(err, qt.IsNil)
			apply := []string{"schema", "apply", "--db-url", server, "--schema-file", run.file, "--schemas", run.app + "," + run.other}

			applied := runPtahIn(c, append(apply, "--auto-approve")...)
			planned := runPtahIn(c, append(apply, "--dry-run")...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
			c.Assert(run.otherPrivileges(c, run.other), qt.Equals, "")
			c.Assert(run.otherPrivileges(c, literalGrantPattern(run.other)), qt.Equals, "SELECT")
		})
	}
}
