//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// planRoutineDesired declares routines whose bodies are not one BEGIN ... END
// block. Such a body runs to the end of its batch, so in a plan file that does
// not end each batch a routine takes the statement after it into its body.
const planRoutineDesired = `CREATE TABLE a (id int NOT NULL);
GO
CREATE ROLE app_reader;
GO
CREATE PROCEDURE p AS SET NOCOUNT ON; SELECT 2;
GO
CREATE PROCEDURE q AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END;
GO
GRANT SELECT ON a TO app_reader;
GO
`

// TestSchemaApplyRunsASavedSQLServerPlanWithRoutinesE2E saves a plan in the
// Atlas format and applies it. The server then holds each procedure whole.
func TestSchemaApplyRunsASavedSQLServerPlanWithRoutinesE2E(t *testing.T) {
	c := qt.New(t)
	target, dev := sqlServerTableOf(c), sqlServerTableOf(c)
	dir := c.TempDir()
	schema := filepath.Join(dir, "want.sql")
	c.Assert(os.WriteFile(schema, []byte(planRoutineDesired), 0o600), qt.IsNil)
	plan := filepath.Join(dir, "p.plan.hcl")
	options := clirun.Options{Dir: dir, Env: []string{"PTAH_TRUST_REPLAY_SQL=1"}}

	saved := clirun.Run(c, clirun.Compat, options, "schema", "plan", "--from", target,
		"--to", "file://"+filepath.ToSlash(schema), "--dev-url", dev, "--save", "--auto-approve", "-o", plan)
	c.Assert(saved.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", saved.Stdout, saved.Stderr))
	applied := clirun.Run(c, clirun.Compat, options, "schema", "apply", "--url", target,
		"--plan", "file://"+filepath.ToSlash(plan), "--to", "file://"+filepath.ToSlash(schema), "--dev-url", dev, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	var bodies string
	c.Assert(connectDevDialect(c, target).QueryRowContext(c.Context(),
		"SELECT STRING_AGG(SUBSTRING(m.definition, CHARINDEX('SET NOCOUNT', m.definition), 200), ' | ') WITHIN GROUP (ORDER BY p.name) "+
			"FROM sys.procedures AS p JOIN sys.sql_modules AS m ON m.object_id = p.object_id",
	).Scan(&bodies), qt.IsNil)
	c.Assert(bodies, qt.Equals, "SET NOCOUNT ON; SELECT 2; | SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END;")
	var grants int
	c.Assert(connectDevDialect(c, target).QueryRowContext(c.Context(),
		"SELECT COUNT(*) FROM sys.database_permissions WHERE permission_name = 'SELECT' AND major_id = OBJECT_ID('a') "+
			"AND grantee_principal_id = DATABASE_PRINCIPAL_ID('app_reader')",
	).Scan(&grants), qt.IsNil)
	c.Assert(grants, qt.Equals, 1)

	again := clirun.Run(c, clirun.Compat, options, "schema", "apply", "--url", target,
		"--to", "file://"+filepath.ToSlash(schema), "--dev-url", dev, "--auto-approve")
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced")
}
