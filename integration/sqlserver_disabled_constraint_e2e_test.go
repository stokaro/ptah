//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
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

// sqlServerConstrainedTables creates p and t, whose CHECK ck_n and foreign
// key fk_p the schema file sqlServerConstrainedDocument states, runs setup,
// and answers the database's URL and the file's path.
func sqlServerConstrainedTables(c *qt.C, setup ...string) (database, document string) {
	c.Helper()
	database = createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.SQLServer),
		"ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s",
		replaceSQLServerDatabase)
	tables := "CREATE TABLE dbo.p (id int PRIMARY KEY);\n" +
		"CREATE TABLE dbo.t (id int PRIMARY KEY, n int, p_id int, " +
		"CONSTRAINT ck_n CHECK (n > 0), CONSTRAINT fk_p FOREIGN KEY (p_id) REFERENCES dbo.p (id));\n"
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
