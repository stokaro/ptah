//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// sqlServerConstraintStates answers is_disabled and is_not_trusted of every
// CHECK and foreign key in the database at url, as `name disabled untrusted`
// rows in name order.
func sqlServerConstraintStates(c *qt.C, url string) []string {
	c.Helper()
	rows, err := connectDevDialect(c, url).QueryContext(c.Context(), `
		SELECT CONCAT(name, ' ', is_disabled, ' ', is_not_trusted) FROM sys.check_constraints
		UNION ALL
		SELECT CONCAT(name, ' ', is_disabled, ' ', is_not_trusted) FROM sys.foreign_keys
		ORDER BY 1`)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var states []string
	for rows.Next() {
		var state string
		c.Assert(rows.Scan(&state), qt.IsNil)
		states = append(states, state)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return states
}

// sqlServerConstrainedDDL creates p and t, with the CHECK ck_n and the foreign
// key fk_p on t.
const sqlServerConstrainedDDL = "CREATE TABLE dbo.p (id int PRIMARY KEY);\n" +
	"CREATE TABLE dbo.t (id int PRIMARY KEY, n int, p_id int, " +
	"CONSTRAINT ck_n CHECK (n > 0), CONSTRAINT fk_p FOREIGN KEY (p_id) REFERENCES dbo.p (id));\n"

// sqlServerConstrainedTables runs sqlServerConstrainedDDL and then setup on a
// new database, writes sqlServerConstrainedDDL to a schema file, and answers
// the database's URL and the file's path.
func sqlServerConstrainedTables(c *qt.C, setup ...string) (database, document string) {
	c.Helper()
	database = createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.SQLServer),
		"ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s",
		replaceSQLServerDatabase)
	tables := sqlServerConstrainedDDL
	conn := connectDevDialect(c, database)
	for _, statement := range append([]string{tables}, setup...) {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	document = filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(document, []byte(tables), 0o600), qt.IsNil)
	return database, document
}

// TestSchemaApplyEnablesASQLServerConstraintTheServerDoesNotCheck_HappyPath
// applies a schema file stating ck_n and fk_p enforced to a database that
// holds them disabled with NOCHECK CONSTRAINT, or enabled again without
// checking the rows, so the server does not trust them. The plan enables each
// one and checks every row, and the server reads both back enabled and
// trusted. Without the read of is_disabled and is_not_trusted the run reports
// the schemas synced and the constraints stay as they were (stokaro/ptah#7352).
func TestSchemaApplyEnablesASQLServerConstraintTheServerDoesNotCheck_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		setup []string
	}{
		{name: "disabled", setup: []string{"ALTER TABLE dbo.t NOCHECK CONSTRAINT ck_n", "ALTER TABLE dbo.t NOCHECK CONSTRAINT fk_p"}},
		{name: "enabled without checking the rows", setup: []string{
			"ALTER TABLE dbo.t NOCHECK CONSTRAINT ALL", "ALTER TABLE dbo.t CHECK CONSTRAINT ALL",
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database, document := sqlServerConstrainedTables(c, test.setup...)

			run := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

			c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stdout, qt.Contains, "ALTER TABLE [dbo].[t] WITH CHECK CHECK CONSTRAINT [ck_n];")
			c.Assert(run.Stdout, qt.Contains, "ALTER TABLE [dbo].[t] WITH CHECK CHECK CONSTRAINT [fk_p];")
			c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"ck_n 0 0", "fk_p 0 0"})
		})
	}
}

// TestSchemaApplyEnablesASQLServerConstraintTheServerDoesNotCheck_FailurePath
// applies the same file to a database holding both constraints disabled and a
// row the foreign key refuses. ck_n is enabled first and fk_p fails with error
// 547, and the migration's transaction takes both back: the server still
// holds both disabled and untrusted.
func TestSchemaApplyEnablesASQLServerConstraintTheServerDoesNotCheck_FailurePath(t *testing.T) {
	c := qt.New(t)
	database, document := sqlServerConstrainedTables(c,
		"ALTER TABLE dbo.t NOCHECK CONSTRAINT ck_n", "ALTER TABLE dbo.t NOCHECK CONSTRAINT fk_p",
		"INSERT INTO dbo.t (id, n, p_id) VALUES (1, 5, 99)")

	run := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

	c.Assert(run.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", run.Stdout))
	c.Assert(run.Stderr, qt.Matches, `(?s).*conflicted with the FOREIGN KEY constraint "fk_p".*\(547\).*`)
	c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"ck_n 1 1", "fk_p 1 1"})
}

// TestSchemaInspectDescribesADisabledSQLServerConstraint_HappyPath inspects a
// database holding ck_n and fk_p disabled, and a row each one refuses, in each
// format that can state the disabled state, and diffs the database against
// its own description. The description states both constraints disabled, so
// the diff plans nothing. Without the disabled state in the description the
// diff plans the enable, which fails with error 547 on the row
// (stokaro/ptah#7359).
func TestSchemaInspectDescribesADisabledSQLServerConstraint_HappyPath(t *testing.T) {
	tests := []struct {
		format, file, wantStated string
	}{
		{format: "sql", file: "schema.sql", wantStated: "ALTER TABLE [dbo].[t] NOCHECK CONSTRAINT [fk_p];"},
		{format: "hcl", file: "schema.hcl", wantStated: "disabled = true"},
	}
	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)
			database, _ := sqlServerConstrainedTables(c,
				"ALTER TABLE dbo.t NOCHECK CONSTRAINT ck_n", "ALTER TABLE dbo.t NOCHECK CONSTRAINT fk_p",
				"INSERT INTO dbo.t (id, n, p_id) VALUES (1, -1, 99)")
			inspect := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", database, "--format", test.format)
			c.Assert(inspect.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspect.Stderr))
			description := filepath.Join(c.TempDir(), test.file)
			c.Assert(os.WriteFile(description, []byte(inspect.Stdout), 0o600), qt.IsNil)

			diff := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", description)

			c.Assert(inspect.Stdout, qt.Contains, test.wantStated)
			c.Assert(diff.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", diff.Stderr))
			c.Assert(diff.Stdout, qt.Contains, "Schemas are synced, no changes to be made.")
			c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"ck_n 1 1", "fk_p 1 1"})
		})
	}
}

// TestSchemaApplyDisablesASQLServerConstraintTheSchemaDeclaresDisabled_HappyPath
// applies a schema file that states ck_n and fk_p disabled to a database that
// holds them enabled and trusted, or does not hold them. The plan disables
// each one, creating a missing one first, and the server reads both back
// disabled and untrusted. Without the comparison of the disabled state the run
// reports the schemas synced over the enabled constraints (stokaro/ptah#7359).
func TestSchemaApplyDisablesASQLServerConstraintTheSchemaDeclaresDisabled_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		setup []string
	}{
		{name: "enabled"},
		{name: "absent", setup: []string{"ALTER TABLE dbo.t DROP CONSTRAINT ck_n", "ALTER TABLE dbo.t DROP CONSTRAINT fk_p"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database, _ := sqlServerConstrainedTables(c, test.setup...)
			document := filepath.Join(c.TempDir(), "disabled.sql")
			c.Assert(os.WriteFile(document, []byte(sqlServerConstrainedDDL+
				"ALTER TABLE dbo.t NOCHECK CONSTRAINT ck_n;\nALTER TABLE dbo.t NOCHECK CONSTRAINT fk_p;\n"), 0o600), qt.IsNil)

			run := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

			c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stdout, qt.Contains, "ALTER TABLE [dbo].[t] NOCHECK CONSTRAINT [ck_n];")
			c.Assert(run.Stdout, qt.Contains, "ALTER TABLE [dbo].[t] NOCHECK CONSTRAINT [fk_p];")
			c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"ck_n 1 1", "fk_p 1 1"})
		})
	}
}

// TestMigrationsDownDropsATableCreatedWithADisabledSQLServerConstraint_HappyPath
// generates the migration that creates t with ck_n disabled, applies it, and
// inserts a row ck_n refuses. The down migration drops t. Validating ck_n
// first, the rollback fails with error 547 on that row and never reaches the
// drop (stokaro/ptah#7359).
func TestMigrationsDownDropsATableCreatedWithADisabledSQLServerConstraint_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.SQLServer),
		"ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s",
		replaceSQLServerDatabase)
	document := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(document, []byte("CREATE TABLE dbo.t (id int PRIMARY KEY, n int, CONSTRAINT ck_n CHECK (n > 0));\n"+
		"ALTER TABLE dbo.t NOCHECK CONSTRAINT ck_n;\n"), 0o600), qt.IsNil)
	dir := c.TempDir()
	generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", database,
		"--schema-file", document, "--migrations-dir", dir)
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	_, err := connectDevDialect(c, database).ExecContext(c.Context(), "INSERT INTO dbo.t (id, n) VALUES (1, -1)")
	c.Assert(err, qt.IsNil)

	down := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "down", "--db-url", database,
		"--migrations-dir", dir, "--target", "0", "--confirm")

	c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", down.Stdout, down.Stderr))
	c.Assert(sqlServerConstraintStates(c, database), qt.HasLen, 0)
	var tables int
	c.Assert(connectDevDialect(c, database).QueryRowContext(c.Context(),
		"SELECT COUNT(*) FROM sys.tables WHERE name = 't'").Scan(&tables), qt.IsNil)
	c.Assert(tables, qt.Equals, 0)
}

// TestMigrationsDownDisablesASQLServerConstraintTheMigrationEnabled_HappyPath
// generates the migration that enables ck_n, which the database holds
// disabled, applies it, and rolls it back. The rollback disables ck_n again,
// so the server reads it back disabled and untrusted, as it was.
func TestMigrationsDownDisablesASQLServerConstraintTheMigrationEnabled_HappyPath(t *testing.T) {
	c := qt.New(t)
	database, document := sqlServerConstrainedTables(c, "ALTER TABLE dbo.t NOCHECK CONSTRAINT ck_n")
	dir := c.TempDir()
	generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", database,
		"--schema-file", document, "--migrations-dir", dir)
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"ck_n 0 0", "fk_p 0 0"})

	down := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "down", "--db-url", database,
		"--migrations-dir", dir, "--target", "0", "--confirm")

	c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", down.Stdout, down.Stderr))
	c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"ck_n 1 1", "fk_p 0 0"})
}

// TestMigrationsDownRestoresADisabledSQLServerConstraint_HappyPath holds ck_n
// disabled over a row it refuses, generates the migration that replaces ck_n
// with another condition or drops it, applies it, and rolls it back. The
// rollback adds ck_n back without checking the rows and disables it, so the
// server reads it back disabled and untrusted, with its condition. Added
// checked, as a constraint the server enforces, the rollback fails with error
// 547 on that row (stokaro/ptah#7370).
func TestMigrationsDownRestoresADisabledSQLServerConstraint_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		document string
	}{
		{name: "replaced", document: strings.Replace(sqlServerConstrainedDDL, "CHECK (n > 0)", "CHECK (n >= 0)", 1)},
		{name: "dropped", document: strings.Replace(sqlServerConstrainedDDL, "CONSTRAINT ck_n CHECK (n > 0), ", "", 1)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database, _ := sqlServerConstrainedTables(c, "ALTER TABLE dbo.t NOCHECK CONSTRAINT ck_n", "INSERT INTO dbo.t (id, n) VALUES (1, 0)")
			document := filepath.Join(c.TempDir(), "changed.sql")
			c.Assert(os.WriteFile(document, []byte(test.document), 0o600), qt.IsNil)
			dir := c.TempDir()
			generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", database,
				"--schema-file", document, "--migrations-dir", dir)
			c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
			up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir,
				"--allow-destructive")
			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))

			down := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "down", "--db-url", database,
				"--migrations-dir", dir, "--target", "0", "--confirm")

			c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", down.Stdout, down.Stderr))
			c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"ck_n 1 1", "fk_p 0 0"})
			var condition string
			c.Assert(connectDevDialect(c, database).QueryRowContext(c.Context(),
				"SELECT definition FROM sys.check_constraints WHERE name = 'ck_n'").Scan(&condition), qt.IsNil)
			c.Assert(condition, qt.Equals, "([n]>(0))")
		})
	}
}

// TestSchemaApplyAddsADisabledSQLServerConstraintOverRowsItRefuses_HappyPath
// applies a schema file that declares ck_n disabled to a table that holds a
// row ck_n refuses and no ck_n. The plan adds ck_n without checking the rows
// and disables it, and the server reads it back disabled and untrusted.
// Added checked, the apply fails with error 547 on that row
// (stokaro/ptah#7370).
func TestSchemaApplyAddsADisabledSQLServerConstraintOverRowsItRefuses_HappyPath(t *testing.T) {
	c := qt.New(t)
	database, _ := sqlServerConstrainedTables(c, "ALTER TABLE dbo.t DROP CONSTRAINT ck_n", "INSERT INTO dbo.t (id, n) VALUES (1, 0)")
	document := filepath.Join(c.TempDir(), "disabled.sql")
	c.Assert(os.WriteFile(document, []byte(sqlServerConstrainedDDL+"ALTER TABLE dbo.t NOCHECK CONSTRAINT ck_n;\n"), 0o600), qt.IsNil)

	run := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stdout, qt.Contains, "ALTER TABLE [dbo].[t] WITH NOCHECK ADD CONSTRAINT [ck_n] CHECK (n > 0);\nGO\n"+
		"ALTER TABLE [dbo].[t] NOCHECK CONSTRAINT [ck_n];")
	c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"ck_n 1 1", "fk_p 0 0"})
}
