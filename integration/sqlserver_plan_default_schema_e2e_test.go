//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// A saved plan names u without a schema, as a migration file does, but unlike
// a migration file it is bound to the read it was computed from: the read
// reaches the default schema of the login that plans, and the plan records
// it. Applied by a login whose default schema is another one, ALTER TABLE [u]
// would change that schema's u, so the apply reads the target again and
// refuses before it runs a statement. The database holds dbo.u and app.u of
// the same shape, primary key name included, so the schema is the one
// difference between the two reads; the desired schema adds a column c to u.

// planDefaultSchemaDesired is the desired schema every test plans.
const planDefaultSchemaDesired = "CREATE TABLE u (id int NOT NULL CONSTRAINT pk_u PRIMARY KEY, c int NULL);\n"

// planDefaultSchemaFixture is the database, a login whose default schema is
// app, a plan file sa saved through each surface, the desired schema, and the
// dev database the Atlas plan is replayed on.
type planDefaultSchemaFixture struct {
	admin, app     string
	native, compat string
	schema, devURL string
}

func newPlanDefaultSchemaFixture(c *qt.C) planDefaultSchemaFixture {
	c.Helper()
	admin := sqlServerTableOf(c,
		"CREATE TABLE dbo.u (id int NOT NULL CONSTRAINT pk_u PRIMARY KEY)",
	)
	fixture := planDefaultSchemaFixture{
		admin:  admin,
		app:    sqlServerAppLogin(c, admin),
		native: filepath.Join(c.TempDir(), "sa.plan.json"),
		compat: filepath.Join(c.TempDir(), "sa.plan.hcl"),
		schema: filepath.Join(c.TempDir(), "schema.sql"),
		devURL: sqlServerTableOf(c),
	}
	_, err := connectDevDialect(c, admin).ExecContext(c.Context(), "CREATE TABLE app.u (id int NOT NULL CONSTRAINT pk_u PRIMARY KEY)")
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(fixture.schema, []byte(planDefaultSchemaDesired), 0o600), qt.IsNil)

	native := runPtahIn(c, "schema", "plan", "--db-url", admin, "--schema-file", fixture.schema, "--output", fixture.native)
	c.Assert(native.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", native.Stdout, native.Stderr))
	compat := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()}, "schema", "plan",
		"--from", admin, "--to", "file://"+filepath.ToSlash(fixture.schema), "--dev-url", fixture.devURL,
		"--save", "--auto-approve", "-o", fixture.compat,
	)
	c.Assert(compat.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", compat.Stdout, compat.Stderr))
	return fixture
}

// planDefaultSchemaColumns is the columns of dbo.u and of app.u.
func planDefaultSchemaColumns(c *qt.C, admin string) string {
	c.Helper()
	var columns string
	c.Assert(connectDevDialect(c, admin).QueryRowContext(c.Context(),
		"SELECT STRING_AGG(CONCAT(SCHEMA_NAME(t.schema_id), '.', t.name, '.', col.name), ', ') "+
			"WITHIN GROUP (ORDER BY SCHEMA_NAME(t.schema_id), col.column_id) "+
			"FROM sys.tables AS t JOIN sys.columns AS col ON col.object_id = t.object_id WHERE t.name = N'u'",
	).Scan(&columns), qt.IsNil)
	return columns
}

// TestSchemaApplyRefusesASQLServerPlanUnderAnotherDefaultSchemaE2E applies,
// as the app login, the plans sa saved. The native plan names the schema it
// was computed for and the one the URL reaches; the Atlas plan, which records
// no schema, reports the source fingerprint the second read does not match.
// Neither u changes.
func TestSchemaApplyRefusesASQLServerPlanUnderAnotherDefaultSchemaE2E(t *testing.T) {
	c := qt.New(t)
	fixture := newPlanDefaultSchemaFixture(c)

	native := runPtahIn(c, "schema", "apply", "--db-url", fixture.app, "--plan", fixture.native, "--auto-approve")
	compat := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()}, "schema", "apply",
		"--url", fixture.app, "--to", "file://"+filepath.ToSlash(fixture.schema), "--dev-url", fixture.devURL,
		"--plan", "file://"+filepath.ToSlash(fixture.compat), "--auto-approve",
	)

	c.Assert(native.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", native.Stdout, native.Stderr))
	c.Assert(native.Stderr, qt.Contains, `error: pre-planned migration is stale: the plan was computed for schema "dbo", `+
		`and the target URL reaches schema "app" (plan sha256:`)
	c.Assert(compat.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", compat.Stdout, compat.Stderr))
	c.Assert(compat.Stderr, qt.Contains, "Error: pre-planned migration is stale: the target database schema does not match "+
		"the plan's source fingerprint")
	c.Assert(planDefaultSchemaColumns(c, fixture.admin), qt.Equals, "app.u.id, dbo.u.id")
}

// TestSchemaApplyRunsASQLServerPlanUnderItsOwnDefaultSchemaE2E is the
// control: sa applies its native plan, and the column lands on dbo.u alone.
func TestSchemaApplyRunsASQLServerPlanUnderItsOwnDefaultSchemaE2E(t *testing.T) {
	c := qt.New(t)
	fixture := newPlanDefaultSchemaFixture(c)

	applied := runPtahIn(c, "schema", "apply", "--db-url", fixture.admin, "--plan", fixture.native, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(planDefaultSchemaColumns(c, fixture.admin), qt.Equals, "app.u.id, dbo.u.id, dbo.u.c")
}
