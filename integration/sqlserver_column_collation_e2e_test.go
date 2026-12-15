//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

func TestSQLServerColumnCollationE2E(t *testing.T) {
	c := qt.New(t)
	const (
		original     = "Latin1_General_CI_AS"
		changed      = "Latin1_General_BIN"
		inherited    = "SQL_Latin1_General_CP1_CI_AS"
		table        = "CREATE TABLE dbo.t (id int PRIMARY KEY, s varchar(20) COLLATE "
		getCollation = "SELECT collation_name FROM sys.columns WHERE object_id = OBJECT_ID('dbo.t') AND name = 's'"
	)
	database, db := collatedSQLServerDatabase(c, inherited)
	declaredSQLServerExec(c, db, table+original+" NULL)", "INSERT INTO dbo.t VALUES (1, 'kept')")
	dir := c.TempDir()
	file := func(name, contents string) string {
		path := filepath.Join(dir, name)
		c.Assert(os.WriteFile(path, []byte(contents), 0o600), qt.IsNil)
		return path
	}
	sql := file("desired.sql", table+changed+" NULL);\n")
	run := func(args ...string) string {
		result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, args...)
		c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", result.Stdout, result.Stderr))
		return result.Stdout
	}
	forward := run("schema", "diff", "--from", database, "--to", sql)
	backward := run("schema", "diff", "--from", sql, "--to", database)

	// The native command reads SQL file types as portable types. A reflected
	// HCL declaration and the compatibility command keep the server's types.
	c.Assert(forward, qt.Contains, "ALTER COLUMN [s] NVARCHAR(20) COLLATE "+changed+" NULL")
	c.Assert(backward, qt.Contains, "ALTER COLUMN [s] VARCHAR(20) COLLATE "+original+" NULL")
	inspectedSQL := run("schema", "inspect", "--db-url", database, "--format", "sql")
	c.Assert(inspectedSQL, qt.Contains, "[s] VARCHAR(20) COLLATE "+original)
	inspectedHCL := run("schema", "inspect", "--db-url", database, "--format", "hcl")
	c.Assert(inspectedHCL, qt.Contains, `"`+original+`"`)
	desiredHCL := file("desired.hcl", strings.Replace(inspectedHCL, original, changed, 1))
	migrations := filepath.Join(dir, "migrations")
	run("migrations", "generate", "--db-url", database, "--schema-file", desiredHCL, "--migrations-dir", migrations)
	run("migrations", "up", "--db-url", database, "--migrations-dir", migrations, "--allow-destructive")
	c.Assert(heldColumns(c, database, getCollation), qt.Equals, changed)
	c.Assert(run("schema", "diff", "--from", database, "--to", desiredHCL), qt.Contains, "Schemas are synced")
	run("migrations", "down", "--db-url", database, "--migrations-dir", migrations, "--target", "0", "--confirm")
	c.Assert(heldColumns(c, database, getCollation), qt.Equals, original)
	c.Assert(heldColumns(c, database, "SELECT s FROM dbo.t"), qt.Equals, "kept")

	for _, clause := range []string{"", " COLLATE DATABASE_DEFAULT"} {
		declaration := file("inherited.sql", "CREATE TABLE dbo.t (id int PRIMARY KEY, s varchar(20)"+clause+" NULL);\n")
		declaredSQLServerExec(c, db, "ALTER TABLE dbo.t ALTER COLUMN s nvarchar(20) COLLATE "+original+" NULL")
		collatedApply(c, database, "dbo", declaration, "--auto-approve")
		c.Assert(heldColumns(c, database, getCollation), qt.Equals, inherited)
		c.Assert(run("schema", "diff", "--from", database, "--to", declaration), qt.Contains, "Schemas are synced")
	}

	empty, _ := collatedSQLServerDatabase(c, inherited)
	c.Assert(run("schema", "diff", "--from", empty, "--to", sql), qt.Contains, "[s] NVARCHAR(20) COLLATE "+changed)
	c.Assert(run("schema", "diff", "--from", empty, "--to", desiredHCL), qt.Contains, "[s] VARCHAR(20) COLLATE "+changed)
}

func TestSQLServerColumnCollationRefusesLossyCodePageE2E(t *testing.T) {
	for _, typ := range []string{"varchar(20)", "text"} {
		t.Run(typ, func(t *testing.T) {
			c := qt.New(t)
			database, db := collatedSQLServerDatabase(c, "Cyrillic_General_CI_AS")
			declaredSQLServerExec(c, db,
				"CREATE TABLE dbo.t (id int PRIMARY KEY, s "+typ+" NULL)",
				"INSERT INTO dbo.t VALUES (1, N'Привет')")
			inspected := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", database, "--format", "hcl")
			c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("%s", inspected.Stderr))
			c.Assert(inspected.Stdout, qt.Contains, `"Cyrillic_General_CI_AS"`)
			desired := filepath.Join(c.TempDir(), "schema.hcl")
			c.Assert(os.WriteFile(desired, []byte(strings.Replace(inspected.Stdout, "Cyrillic_General_CI_AS", "Latin1_General_CI_AS", 1)), 0o600), qt.IsNil)

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--schema-file", desired, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stderr, qt.Contains, "converts text to the code page of the destination collation")
			c.Assert(heldColumns(c, database, "SELECT CONVERT(nvarchar(20), s) FROM dbo.t"), qt.Equals, "Привет")
			c.Assert(heldColumns(c, database, "SELECT collation_name FROM sys.columns WHERE object_id = OBJECT_ID('dbo.t') AND name = 's'"),
				qt.Equals, "Cyrillic_General_CI_AS")
		})
	}
}

func TestSQLServerColumnCollationDependentsE2E(t *testing.T) {
	c := qt.New(t)
	const (
		before    = "Latin1_General_CI_AS"
		after     = "Latin1_General_BIN"
		collation = "SELECT collation_name FROM sys.columns WHERE object_id = OBJECT_ID('dbo.t') AND name = 's'"
	)
	database, db := collatedSQLServerDatabase(c, before)
	declaredSQLServerExec(c, db, "CREATE TABLE dbo.t (id int PRIMARY KEY, s varchar(20) NOT NULL "+
		"CONSTRAINT df_t_s DEFAULT 'kept', CONSTRAINT ck_t_s CHECK (LEN(s) > 0))", "INSERT INTO dbo.t (id) VALUES (1)")
	document := func(from, to string) string {
		inspected := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", database, "--format", "hcl")
		c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("%s", inspected.Stderr))
		c.Assert(inspected.Stdout, qt.Contains, `"`+from+`"`)
		file := filepath.Join(c.TempDir(), "schema.hcl")
		c.Assert(os.WriteFile(file, []byte(strings.Replace(inspected.Stdout, from, to, 1)), 0o600), qt.IsNil)
		return file
	}
	changed := document(before, after)
	plan := collatedApply(c, database, "dbo", changed, "--dry-run")
	checkDropped := strings.Index(plan.Stdout, "DROP CONSTRAINT [ck_t_s]")
	columnChanged := strings.Index(plan.Stdout, "ALTER COLUMN [s] VARCHAR(20) COLLATE "+after)
	checkRestored := strings.Index(plan.Stdout, "ADD CONSTRAINT [ck_t_s] CHECK")
	c.Assert(checkDropped >= 0 && checkDropped < columnChanged && columnChanged < checkRestored, qt.IsTrue,
		qt.Commentf("plan:\n%s", plan.Stdout))
	c.Assert(plan.Stdout, qt.Not(qt.Contains), "DROP CONSTRAINT [df_t_s]")
	collatedApply(c, database, "dbo", changed, "--auto-approve")
	c.Assert(heldColumns(c, database, collation), qt.Equals, after)
	c.Assert(heldColumns(c, database, "SELECT s FROM dbo.t"), qt.Equals, "kept")

	declaredSQLServerExec(c, db, "CREATE INDEX ix_t_s ON dbo.t(s)")
	blocked := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database,
		"--schema-file", document(after, before), "--auto-approve")
	c.Assert(blocked.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(blocked.Stderr, qt.Contains, "ix_t_s")
	c.Assert(heldColumns(c, database, collation), qt.Equals, after)
}
