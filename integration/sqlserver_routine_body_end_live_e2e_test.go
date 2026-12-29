//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	_ "github.com/microsoft/go-mssqldb" // registers the sqlserver driver for database/sql

	"ptah.run/internal/clirun"
)

const (
	// openRoutineBody creates a procedure whose body is more than the block it
	// holds. SQL Server reads the rest of the batch as part of that body, so a
	// CREATE TABLE after it is created only where a GO line stands between.
	openRoutineBody = "CREATE PROCEDURE dbo.p AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END;\n"
	afterRoutine    = "CREATE TABLE dbo.after_it (a int);\n"

	// routineBodyEndRefusal is what every command says about the two after the
	// place of the CREATE.
	routineBodyEndRefusal = "cannot tell where the routine body ends: CREATE can be part of the body or stand after it, " +
		"and no GO line follows. SQL Server reads it as part of the body; write GO where the body ends"

	// routineBodyObjects names the objects of dbo the files here create, and
	// "" for none.
	routineBodyObjects = `SELECT COALESCE(STRING_AGG(CONVERT(nvarchar(max), name), ',') WITHIN GROUP (ORDER BY name), '')
		FROM sys.objects WHERE name IN ('p', 'after_it', 'first_table')`

	// routineBodyVersions counts the versions either revision table records.
	routineBodyVersions = `DECLARE @n int = 0;
		IF OBJECT_ID('dbo.schema_migrations') IS NOT NULL
			EXEC sp_executesql N'SELECT @n = @n + COUNT(*) FROM dbo.schema_migrations', N'@n int OUTPUT', @n OUTPUT;
		IF OBJECT_ID('dbo.atlas_schema_revisions') IS NOT NULL
			EXEC sp_executesql N'SELECT @n = @n + COUNT(*) FROM dbo.atlas_schema_revisions', N'@n int OUTPUT', @n OUTPUT;
		SELECT CONVERT(varchar(10), @n)`

	// routineBodyText is the procedure's text as the server stores it.
	routineBodyText = "SELECT OBJECT_DEFINITION(OBJECT_ID('dbo.p'))"
)

// nativeRoutineBodyDir writes up as the second of two pending migrations and
// returns the directory.
func nativeRoutineBodyDir(c *qt.C, up string) string {
	c.Helper()
	dir := c.TempDir()
	writeFiles(c, dir, map[string]string{
		"0000000001_first.up.sql":   "CREATE TABLE dbo.first_table (a int);\n",
		"0000000001_first.down.sql": "DROP TABLE dbo.first_table;\n",
		"0000000002_p.up.sql":       up,
		"0000000002_p.down.sql":     "DROP PROCEDURE dbo.p;\n",
	})
	return dir
}

// compatRoutineBodyDir is nativeRoutineBodyDir in the Atlas layout, as the URL
// of the directory.
func compatRoutineBodyDir(c *qt.C, up string) string {
	c.Helper()
	dir := c.TempDir()
	writeFiles(c, dir, map[string]string{
		"20260101000001_first.sql": "CREATE TABLE dbo.first_table (a int);\n",
		"20260101000002_p.sql":     up,
	})
	dirURL := "file://" + filepath.ToSlash(dir)
	hashed := clirun.Run(c, clirun.Compat, clirun.Options{}, "migrate", "hash", "--dir", dirURL)
	c.Assert(hashed.ExitCode, qt.Equals, 0, qt.Commentf("%s", hashed.Stderr))
	return dirURL
}

// A migration that leaves untold where a routine's body ends is refused before
// the run sends anything: no object of it or of the file before it is in the
// catalog, and no version is recorded, in every transaction mode and through
// both binaries.
func TestSQLServerRefusesAnUntoldRoutineEndLiveE2E(t *testing.T) {
	c := qt.New(t)
	native := nativeRoutineBodyDir(c, openRoutineBody+afterRoutine)
	compat := compatRoutineBodyDir(c, openRoutineBody+afterRoutine)
	up, apply := []string{"migrations", "up", "--migrations-dir", native}, []string{"migrate", "apply", "--dir", compat}
	tests := []struct {
		name     string
		target   clirun.Target
		command  []string
		mode     string
		database string
		wantExit int
		wantFile string
	}{
		{name: "ptah, a transaction for a file", target: clirun.Ptah, command: up, mode: "file", database: "--db-url", wantExit: 2, wantFile: "0000000002_p.up.sql"},
		{name: "ptah, a transaction for the run", target: clirun.Ptah, command: up, mode: "all", database: "--db-url", wantExit: 2, wantFile: "0000000002_p.up.sql"},
		{name: "ptah, no transaction", target: clirun.Ptah, command: up, mode: "none", database: "--db-url", wantExit: 2, wantFile: "0000000002_p.up.sql"},
		{name: "ptah-compat, a transaction for a file", target: clirun.Compat, command: apply, mode: "file", database: "--url", wantExit: 1, wantFile: "20260101000002_p.sql"},
		{name: "ptah-compat, a transaction for the run", target: clirun.Compat, command: apply, mode: "all", database: "--url", wantExit: 1, wantFile: "20260101000002_p.sql"},
		{name: "ptah-compat, no transaction", target: clirun.Compat, command: apply, mode: "none", database: "--url", wantExit: 1, wantFile: "20260101000002_p.sql"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c)

			refused := clirun.Run(c, test.target, clirun.Options{},
				slices.Concat(test.command, []string{"--tx-mode", test.mode, test.database, database})...)

			c.Assert(refused.ExitCode, qt.Equals, test.wantExit, historyComment(refused))
			c.Assert(refused.Stderr, qt.Contains, test.wantFile+": line 2, column 1: "+routineBodyEndRefusal)
			c.Assert(heldColumns(c, database, routineBodyObjects), qt.Equals, "")
			c.Assert(heldColumns(c, database, routineBodyVersions), qt.Equals, "0")
		})
	}
}

// One GO line states either reading. Before the CREATE TABLE it makes the table
// an object of its own, and after it the table is part of the stored body.
func TestSQLServerReadsTheRoutineEndAGoLineStatesLiveE2E(t *testing.T) {
	c := qt.New(t)
	const (
		before  = openRoutineBody + "GO\n" + afterRoutine
		after   = openRoutineBody + afterRoutine + "GO\n"
		ownBody = "BEGIN SELECT 1; END;"
		allBody = "BEGIN SELECT 1; END;\nCREATE TABLE dbo.after_it (a int);"
	)
	tests := []struct {
		name        string
		target      clirun.Target
		args        []string
		database    string
		wantObjects string
		wantBody    string
	}{
		{name: "ptah, GO before the table", target: clirun.Ptah, args: []string{"migrations", "up", "--migrations-dir", nativeRoutineBodyDir(c, before)},
			database: "--db-url", wantObjects: "after_it,first_table,p", wantBody: ownBody},
		{name: "ptah, GO after the table", target: clirun.Ptah, args: []string{"migrations", "up", "--migrations-dir", nativeRoutineBodyDir(c, after)},
			database: "--db-url", wantObjects: "first_table,p", wantBody: allBody},
		{name: "ptah-compat, GO before the table", target: clirun.Compat, args: []string{"migrate", "apply", "--dir", compatRoutineBodyDir(c, before)},
			database: "--url", wantObjects: "after_it,first_table,p", wantBody: ownBody},
		{name: "ptah-compat, GO after the table", target: clirun.Compat, args: []string{"migrate", "apply", "--dir", compatRoutineBodyDir(c, after)},
			database: "--url", wantObjects: "first_table,p", wantBody: allBody},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c)

			applied := clirun.Run(c, test.target, clirun.Options{}, append(test.args, test.database, database)...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(heldColumns(c, database, routineBodyObjects), qt.Equals, test.wantObjects)
			c.Assert(heldColumns(c, database, routineBodyText), qt.Equals,
				"CREATE PROCEDURE dbo.p AS SET NOCOUNT ON; IF 1 = 1 "+test.wantBody)
			c.Assert(heldColumns(c, database, routineBodyVersions), qt.Equals, "2")
		})
	}
}

// Every other command that runs such a file refuses it too: a replay on a dev
// database, a seed and an edited plan. The databases keep what they held.
func TestSQLServerRefusesAnUntoldRoutineEndElsewhereLiveE2E(t *testing.T) {
	c := qt.New(t)
	native := nativeRoutineBodyDir(c, openRoutineBody+afterRoutine)
	compat := compatRoutineBodyDir(c, openRoutineBody+afterRoutine)
	seeds := c.TempDir()
	writeFiles(c, seeds, map[string]string{"001_p.dev.sql": openRoutineBody + afterRoutine})
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(afterRoutine), 0o600), qt.IsNil)
	schemaURL := "file://" + filepath.ToSlash(schema)
	editor := filepath.Join(c.TempDir(), "edit.sh")
	c.Assert(os.WriteFile(editor, fmt.Appendf(nil, "#!/bin/sh\ncat > \"$1\" <<'SQL'\n%sSQL\n", openRoutineBody+afterRoutine), 0o700), qt.IsNil) // #nosec G306 -- the editor must be executable
	tests := []struct {
		name     string
		target   clirun.Target
		args     []string
		database string
	}{
		{name: "migrations lint", target: clirun.Ptah, args: []string{"migrations", "lint", "--migrations-dir", native}, database: "--dev-url"},
		{name: "migrations generate", target: clirun.Ptah, args: []string{"migrations", "generate", "--replay", "--schema-file", schema, "--migrations-dir", native}, database: "--dev-url"},
		{name: "migrate lint", target: clirun.Compat, args: []string{"migrate", "lint", "--dir", compat, "--latest", "1"}, database: "--dev-url"},
		{name: "migrate diff", target: clirun.Compat, args: []string{"migrate", "diff", "next", "--dir", compat, "--to", schemaURL}, database: "--dev-url"},
		{name: "seed", target: clirun.Ptah, args: []string{"seed", "--seeds-dir", seeds, "--env", "dev"}, database: "--db-url"},
		{name: "schema apply --edit", target: clirun.Ptah, args: []string{"schema", "apply", "--schema-file", schema, "--edit", "--auto-approve"}, database: "--db-url"},
		{name: "compat schema apply --edit", target: clirun.Compat,
			args: []string{"schema", "apply", "--to", schemaURL, "--dev-url", sqlServerTableOf(c), "--edit", "--auto-approve"}, database: "--url"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c)
			env := append(os.Environ(), "VISUAL="+editor, "PTAH_ALLOW_NONINTERACTIVE_EDIT=1")

			refused := clirun.Run(c, test.target, clirun.Options{Env: env}, append(test.args, test.database, database)...)

			c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
			c.Assert(refused.Stdout+refused.Stderr, qt.Contains, "line 2, column 1: "+routineBodyEndRefusal)
			c.Assert(heldColumns(c, database, routineBodyObjects), qt.Equals, "")
		})
	}
}

// A rollback is refused before its first statement, and the version stays
// applied.
func TestSQLServerRefusesAnUntoldRoutineEndInARollbackLiveE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c)
	dir := c.TempDir()
	writeFiles(c, dir, map[string]string{
		"0000000001_first.up.sql":   "CREATE TABLE dbo.first_table (a int);\n",
		"0000000001_first.down.sql": "DROP TABLE dbo.first_table;\nGO\n" + openRoutineBody + afterRoutine,
	})
	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)
	c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))

	down := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "down", "--db-url", database,
		"--migrations-dir", dir, "--target", "0", "--confirm")

	c.Assert(down.ExitCode, qt.Equals, 2, historyComment(down))
	c.Assert(down.Stderr, qt.Contains, "0000000001_first.down.sql: line 4, column 1: "+routineBodyEndRefusal)
	c.Assert(heldColumns(c, database, routineBodyObjects), qt.Equals, "first_table")
	c.Assert(heldColumns(c, database, routineBodyVersions), qt.Equals, "1")
}

// A migration Ptah writes for a schema with such a procedure, a grant on it
// and a table states where the body ends, so it applies as written.
func TestSQLServerAppliesAGeneratedRoutineBodyLiveE2E(t *testing.T) {
	c := qt.New(t)
	source, target := sqlServerTableOf(c), sqlServerTableOf(c)
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte("CREATE ROLE runner;\nGO\n"+openRoutineBody+"GO\nGRANT EXECUTE ON dbo.p TO runner;\n"+afterRoutine), 0o600), qt.IsNil)
	dir := c.TempDir()
	generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", source,
		"--schema-file", schema, "--migrations-dir", dir)
	c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))

	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
	c.Assert(heldColumns(c, target, routineBodyObjects), qt.Equals, "after_it,p")
	c.Assert(heldColumns(c, target, routineBodyText), qt.Not(qt.Contains), "GRANT")
	c.Assert(heldColumns(c, target, `SELECT CONVERT(varchar(10), COUNT(*)) FROM sys.database_permissions
		WHERE major_id = OBJECT_ID('dbo.p') AND grantee_principal_id = USER_ID('runner')`), qt.Equals, "1")
}

// A procedure can create a table when it runs. A schema file says so with a GO
// after it, and every file Ptah writes for the schema keeps the table in the
// body: a saved plan, an edited one, a migration, and the schema read back.
func TestSQLServerKeepsADeclarationInsideARoutineLiveE2E(t *testing.T) {
	c := qt.New(t)
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte("CREATE PROCEDURE dbo.p AS SET NOCOUNT ON;\n"+afterRoutine+
		"GO\nCREATE TABLE dbo.first_table (a int);\n"), 0o600), qt.IsNil)
	editor := filepath.Join(c.TempDir(), "keep.sh")
	c.Assert(os.WriteFile(editor, []byte("#!/bin/sh\nexit 0\n"), 0o700), qt.IsNil) // #nosec G306 -- the editor must be executable
	planned, edited, generated, migrated := sqlServerTableOf(c), sqlServerTableOf(c), sqlServerTableOf(c), sqlServerTableOf(c)
	plan, dir := filepath.Join(c.TempDir(), "plan.json"), c.TempDir()
	inspected := filepath.Join(c.TempDir(), "inspected.sql")
	for _, args := range [][]string{
		{"schema", "plan", "--db-url", planned, "--schema-file", schema, "--output", plan},
		{"schema", "apply", "--db-url", planned, "--plan", plan, "--auto-approve"},
		{"schema", "apply", "--db-url", edited, "--schema-file", schema, "--edit", "--auto-approve"},
		{"migrations", "generate", "--db-url", generated, "--schema-file", schema, "--migrations-dir", dir},
		{"migrations", "up", "--db-url", migrated, "--migrations-dir", dir},
	} {
		env := append(os.Environ(), "VISUAL="+editor, "PTAH_ALLOW_NONINTERACTIVE_EDIT=1")
		result := clirun.Run(c, clirun.Ptah, clirun.Options{Env: env}, args...)
		c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%v\n%s\n%s", args, result.Stdout, result.Stderr))
	}

	read := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", planned, "--format", "sql")
	c.Assert(read.ExitCode, qt.Equals, 0, historyComment(read))
	c.Assert(os.WriteFile(inspected, []byte(read.Stdout), 0o600), qt.IsNil)

	for _, database := range []string{planned, edited, migrated} {
		c.Assert(heldColumns(c, database, routineBodyObjects), qt.Equals, "first_table,p")
		c.Assert(heldColumns(c, database, routineBodyText), qt.Contains, "CREATE TABLE dbo.after_it (a int)")
		for _, file := range []string{schema, inspected} {
			drift := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "drift", "--db-url", database, "--schema-file", file)
			c.Assert(drift.ExitCode, qt.Equals, 0, historyComment(drift))
		}
	}
}

func TestSQLServerAppliesShortProcedureWithProcedureKeywordInBodyLiveE2E(t *testing.T) {
	c := qt.New(t)
	target := sqlServerTableOf(c)
	schema := filepath.Join(c.TempDir(), "schema.sql")
	const body = "CREATE PROC dbo.wrapper @n int AS BEGIN\n" +
		"  IF @n = 0 DROP PROCEDURE dbo.retired;\n" +
		"  SELECT @n + 1;\nEND;\nGO\n"
	c.Assert(os.WriteFile(schema, []byte(body), 0o600), qt.IsNil)

	result := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply",
		"--db-url", target, "--schema-file", schema, "--auto-approve")

	c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
	var value int
	c.Assert(connectDevDialect(c, target).QueryRowContext(t.Context(), "EXEC dbo.wrapper @n = 41").Scan(&value), qt.IsNil)
	c.Assert(value, qt.Equals, 42)
}
