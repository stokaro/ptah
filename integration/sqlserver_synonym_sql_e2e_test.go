//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSQLServerSchemaInspectSQLReadsSynonymsBackE2E describes a database
// holding two synonyms with `ptah schema inspect --format sql`, and plans the
// description against the database it came from. The SQL reader reads each
// CREATE SYNONYM back, so the plan is empty. The description claims every
// synonym of the schema, so the same file without one of them plans its drop.
func TestSQLServerSchemaInspectSQLReadsSynonymsBackE2E(t *testing.T) {
	c := qt.New(t)
	source := sqlServerBatchScratchDatabase(c)
	db, err := sql.Open("sqlserver", source)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	for _, statement := range []string{
		"CREATE TABLE dbo.t (id int PRIMARY KEY)",
		"CREATE SYNONYM dbo.s FOR dbo.t",
		"CREATE SYNONYM dbo.gone FOR dbo.t",
	} {
		_, err := db.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	const gone = "CREATE SYNONYM [dbo].[gone] FOR [dbo].[t];\nGO\n"
	inspected := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", source, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Contains, gone)
	whole := filepath.Join(c.TempDir(), "inspected.sql")
	c.Assert(os.WriteFile(whole, []byte(inspected.Stdout), 0o600), qt.IsNil)
	partial := filepath.Join(c.TempDir(), "without_gone.sql")
	c.Assert(os.WriteFile(partial, []byte(strings.Replace(inspected.Stdout, gone, "", 1)), 0o600), qt.IsNil)

	same := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "plan", "--db-url", source, "--schema-file", whole)
	dropped := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "plan", "--db-url", source, "--schema-file", partial)

	c.Assert(same.ExitCode, qt.Equals, 0,
		qt.Commentf("description:\n%s\nstdout:\n%s\nstderr:\n%s", inspected.Stdout, same.Stdout, same.Stderr))
	c.Assert(same.Stdout, qt.Contains, "Safety: no executable migration statements")
	c.Assert(dropped.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", dropped.Stdout, dropped.Stderr))
	c.Assert(dropped.Stdout, qt.Contains, "DROP SYNONYM IF EXISTS [dbo].[gone];")
	c.Assert(dropped.Stdout, qt.Not(qt.Contains), "[dbo].[s];")
}

// sqlServerExecAll runs each statement on the database rawURL names.
func sqlServerExecAll(c *qt.C, rawURL string, statements ...string) {
	c.Helper()
	db, err := sql.Open("sqlserver", rawURL)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	for _, statement := range statements {
		_, err := db.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
}

// sqlServerSynonymTargets reads each synonym of dbo as "name=target", the
// target as the server stores it, ordered by name.
func sqlServerSynonymTargets(c *qt.C, rawURL string) []string {
	c.Helper()
	db, err := sql.Open("sqlserver", rawURL)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	rows, err := db.QueryContext(c.Context(),
		"SELECT name, base_object_name FROM sys.synonyms WHERE schema_id = SCHEMA_ID('dbo') ORDER BY name")
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	targets := make([]string, 0)
	for rows.Next() {
		var name, target string
		c.Assert(rows.Scan(&name, &target), qt.IsNil)
		targets = append(targets, name+"="+target)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return targets
}

// TestSQLServerSchemaPlanReadsAGoScriptWithNoSemicolonsE2E plans a script in
// the shape SQL Server's own tools write, each statement ended by a GO line
// and none by a semicolon, against the database it describes. The synonym's
// statement ends at its GO line, so the tables after it are part of the
// desired schema: the plan is empty and drops no table, the one holding a row
// among them.
func TestSQLServerSchemaPlanReadsAGoScriptWithNoSemicolonsE2E(t *testing.T) {
	c := qt.New(t)
	source := sqlServerBatchScratchDatabase(c)
	sqlServerExecAll(c, source,
		"CREATE TABLE dbo.t (id INT)",
		"CREATE SYNONYM dbo.s FOR dbo.t",
		"CREATE TABLE dbo.t2 (id INT)",
		"INSERT INTO dbo.t2 (id) VALUES (1)",
		"CREATE TABLE dbo.t3 (id INT)",
	)
	file := filepath.Join(c.TempDir(), "script.sql")
	script := "CREATE TABLE dbo.t (id INT)\nGO\nCREATE SYNONYM dbo.s FOR dbo.t\nGO\n" +
		"CREATE TABLE dbo.t2 (id INT)\nGO\nCREATE TABLE dbo.t3 (id INT)\nGO\n"
	c.Assert(os.WriteFile(file, []byte(script), 0o600), qt.IsNil)

	plan := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "plan", "--db-url", source, "--schema-file", file)

	c.Assert(plan.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", plan.Stdout, plan.Stderr))
	c.Assert(plan.Stdout, qt.Contains, "Safety: no executable migration statements")
	c.Assert(plan.Stdout, qt.Not(qt.Contains), "DROP")
}

// TestSQLServerSchemaApplyReadsEachSynonymTargetPartE2E applies synonyms whose
// targets carry a comment between two parts, and a name SQL Server reads as
// one identifier although it holds an @. Each target is read part by part, so
// the server stores [dbo].[t] and [dbo].[t@x], and the next plan is empty.
func TestSQLServerSchemaApplyReadsEachSynonymTargetPartE2E(t *testing.T) {
	c := qt.New(t)
	target := sqlServerBatchScratchDatabase(c)
	file := filepath.Join(c.TempDir(), "schema.sql")
	schema := "CREATE TABLE dbo.t (id INT);\nCREATE TABLE dbo.[t@x] (id INT);\n" +
		"CREATE SYNONYM dbo.s1 FOR dbo./* c */t;\nCREATE SYNONYM dbo.s2 FOR dbo. -- note\nt;\n" +
		"CREATE SYNONYM dbo.s3 FOR dbo.t@x;\n"
	c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)

	apply := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
	again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "plan", "--db-url", target, "--schema-file", file)

	c.Assert(apply.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", apply.Stdout, apply.Stderr))
	c.Assert(sqlServerSynonymTargets(c, target), qt.DeepEquals, []string{"s1=[dbo].[t]", "s2=[dbo].[t]", "s3=[dbo].[t@x]"})
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Safety: no executable migration statements")
}

// TestSQLServerSchemaApplyKeepsTheSpacesOfASynonymTarget_HappyPathE2E applies a
// synonym whose target begins with a space, beside a table that has the rest of
// the name. SQL Server creates a synonym for a table it does not hold, so a
// target that lost the space would not be refused: the synonym would read the
// other table.
func TestSQLServerSchemaApplyKeepsTheSpacesOfASynonymTarget_HappyPathE2E(t *testing.T) {
	c := qt.New(t)
	target := sqlServerBatchScratchDatabase(c)
	file := filepath.Join(c.TempDir(), "schema.sql")
	schema := "CREATE TABLE dbo.t (id INT);\nCREATE TABLE dbo.[ t] (id INT);\nCREATE SYNONYM dbo.s FOR [dbo].[ t];\n"
	c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)

	apply := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
	again := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run")

	c.Assert(apply.ExitCode, qt.Equals, 0, historyComment(apply))
	c.Assert(sqlServerSynonymTargets(c, target), qt.DeepEquals, []string{"s=[dbo].[ t]"})
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
}
