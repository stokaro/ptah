//go:build integration

package integration_test

import (
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyOraclePackageGrantE2E declares EXECUTE on a package the
// schema does not create. The read names the grant, so the plan after the
// grant is empty; without the read row, every apply plans the GRANT again. A
// declaration that leaves the grant out plans nothing on it, since no
// declaration can create a package, and the role keeps the privilege. A
// declared revoke reaches it. `ptah db read` prints no GRANT on the package,
// which nothing it prints creates.
func TestSchemaApplyOraclePackageGrantE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccount(c)
	for _, statement := range []string{
		"CREATE PACKAGE pk AS PROCEDURE run; END pk;",
		"CREATE PACKAGE BODY pk AS PROCEDURE run IS BEGIN NULL; END run; END pk;",
	} {
		_, err := account.owner.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	steps := []struct {
		name, statements string
		planned          string
		held             []string
	}{
		{name: "grant", statements: "CREATE ROLE {role};\nGRANT EXECUTE ON pk TO {role};\n",
			planned: "GRANT EXECUTE ON pk TO " + account.role, held: []string{"EXECUTE"}},
		{name: "left out", statements: "CREATE ROLE {role};\n",
			planned: "Schema is synced, no changes to be made.", held: []string{"EXECUTE"}},
		{name: "revoke", statements: "CREATE ROLE {role};\nREVOKE EXECUTE ON pk FROM {role};\n",
			planned: "REVOKE EXECUTE ON PK FROM " + account.role, held: make([]string, 0)},
	}
	for _, step := range steps {
		apply := account.applier(c, "", step.statements)

		applied := apply("--auto-approve")
		settled := apply("--dry-run")

		c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s\nstdout:\n%s\nstderr:\n%s", step.name, applied.Stdout, applied.Stderr))
		c.Assert(applied.Stdout, qt.Contains, step.planned, qt.Commentf("%s", step.name))
		c.Assert(settled.ExitCode, qt.Equals, 0, qt.Commentf("%s\nstdout:\n%s\nstderr:\n%s", step.name, settled.Stdout, settled.Stderr))
		c.Assert(settled.Stdout, qt.Contains, "Schema is synced, no changes to be made.", qt.Commentf("%s", step.name))
		c.Assert(oraclePackagePrivilegesOf(c, account), qt.DeepEquals, step.held, qt.Commentf("%s", step.name))
	}
	_, err := account.owner.ExecContext(c.Context(), "GRANT EXECUTE ON pk TO "+account.role)
	c.Assert(err, qt.IsNil)
	read := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute}, "db", "read", "--db-url", account.url)
	c.Assert(read.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", read.Stderr))
	c.Assert(read.Stdout, qt.Not(qt.Contains), " ON PK ")
}

// oraclePackagePrivilegesOf is what the catalog reports account's role holds
// on its package PK, one privilege per row, in order.
func oraclePackagePrivilegesOf(c *qt.C, account oracleRoutineAccount) []string {
	c.Helper()
	rows, err := account.owner.QueryContext(c.Context(),
		"SELECT privilege FROM all_tab_privs WHERE grantee = :1 AND table_schema = :2 AND table_name = 'PK' AND type = 'PACKAGE' ORDER BY privilege",
		account.role, account.name)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	held := make([]string, 0)
	for rows.Next() {
		var privilege string
		c.Assert(rows.Scan(&privilege), qt.IsNil)
		held = append(held, privilege)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return held
}
