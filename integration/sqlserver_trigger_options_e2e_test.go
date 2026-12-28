//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
)

// sqlServerTriggerTables are the tables of the trigger tests: two schemas hold a
// table t, and both a trigger au.
var sqlServerTriggerTables = []string{"EXEC('CREATE SCHEMA app')", "CREATE TABLE dbo.t (id int)", "CREATE TABLE app.t (id int)"}

const (
	sqlServerTriggerFile = "CREATE SCHEMA app;\nGO\nCREATE TABLE dbo.t (id int);\nCREATE TABLE app.t (id int);\nGO\n" +
		"CREATE TRIGGER au ON dbo.t AFTER INSERT AS SELECT 1\nGO\nCREATE TRIGGER app.au ON app.t AFTER INSERT AS SELECT 1\nGO\n"
	sqlServerTriggerStatus = "SELECT CONCAT(OBJECT_SCHEMA_NAME(object_id), '.', name, ' ', is_disabled) FROM sys.triggers ORDER BY 1"
)

// TestSQLServerTriggerOptionsE2E reads a database that holds a trigger with an
// option or a state Ptah does not write back. The read names it, and a run that leaves it out
// applies the rest and keeps the trigger as it is.
func TestSQLServerTriggerOptionsE2E(t *testing.T) {
	tests := []struct{ name, option, tail, after, want string }{
		{name: "its owner", option: "WITH EXECUTE AS OWNER", want: `trigger "dbo.odd" on table "dbo.t" is created WITH EXECUTE AS OWNER`},
		{name: "a user", option: "WITH EXECUTE AS 'runner'", want: `is created WITH EXECUTE AS 'runner'`},
		{name: "encryption", option: "WITH ENCRYPTION", want: `is created WITH ENCRYPTION`},
		{name: "replication", tail: "NOT FOR REPLICATION", want: `is created NOT FOR REPLICATION`},
		{name: "disabled", after: "DISABLE TRIGGER dbo.odd ON dbo.t", want: `trigger "dbo.odd" on table "dbo.t" is disabled`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, slices.Concat([]string{"CREATE USER runner WITHOUT LOGIN"}, sqlServerTriggerTables, []string{
				"CREATE TRIGGER dbo.odd ON dbo.t " + test.option + " AFTER INSERT " + test.tail + " AS SELECT 1", "SELECT 1; " + test.after,
			})...)
			status := sqlServerColumnTexts(c, database, sqlServerTriggerStatus)
			apply := []string{"schema", "apply", "--db-url", database, "--schema-file", sqlServerSchemaFile(c, sqlServerTriggerFile), "--auto-approve"}

			refused := runPtahIn(c, apply...)
			c.Assert(refused.ExitCode, qt.Equals, 2, historyComment(refused))
			c.Assert(refused.Stderr, qt.Contains, test.want)
			c.Assert(sqlServerColumnTexts(c, database, sqlServerTriggerStatus), qt.DeepEquals, status)

			applied := runPtahIn(c, append(apply, "--exclude", "t.odd[type=trigger]")...)
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(sqlServerColumnTexts(c, database, sqlServerTriggerStatus), qt.DeepEquals,
				append([]string{"app.au 0", "dbo.au 0"}, status...))
		})
	}
}

// sqlServerOwnerTrigger is a table with a trigger a read refuses, as statements
// and as a migration that creates both.
const sqlServerOwnerTrigger = "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n int CONSTRAINT ck_n CHECK (n > 0));\nGO\n" +
	"CREATE TRIGGER dbo.tr ON dbo.t WITH EXECUTE AS OWNER AFTER INSERT AS SELECT 1\nGO\n"

// TestSQLServerExcludedTriggerInARehearsalE2E leaves the trigger out of a run that
// also reads a dev or a shadow database, where the migrations create the same
// trigger, and the target outside the compared scope. The exclusion the refusal
// asks for holds for each of those reads.
func TestSQLServerExcludedTriggerInARehearsalE2E(t *testing.T) {
	c := qt.New(t)
	migrations := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(migrations, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(migrations, "0000000001_init.up.sql"), []byte(sqlServerOwnerTrigger), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(migrations, "0000000001_init.down.sql"), []byte("DROP TABLE dbo.t;\n"), 0o600), qt.IsNil)
	database := sqlServerTableOf(c)
	sqlServerMigrationsUp(c, database, migrations)
	file := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n int CONSTRAINT ck_n CHECK (n > 0));\nCREATE TABLE dbo.w (id int);\n")
	exclude := []string{"--exclude", "t.tr[type=trigger]"}

	rehearsed := runPtahIn(c, append([]string{"schema", "apply", "--db-url", database, "--dev-url", sqlServerTableOf(c), "--schema-file", file, "--dry-run"}, exclude...)...)
	generated := runPtahIn(c, append([]string{"migrations", "generate", "--db-url", database, "--shadow-db", sqlServerTableOf(c), "--trust-replay-sql",
		"--schema-file", file, "--migrations-dir", migrations, "--name", "w"}, exclude...)...)

	c.Assert(rehearsed.ExitCode, qt.Equals, 0, historyComment(rehearsed))
	c.Assert(rehearsed.Stdout, qt.Contains, "CREATE TABLE [dbo].[w]")
	c.Assert(rehearsed.Stdout, qt.Not(qt.Contains), "TRIGGER")
	c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
}

// TestSQLServerReportsBesideATriggerE2E runs the commands that write no SQL from
// what they read on a database with the trigger. None of them refuses it.
// `migrations up` reads the schema to see that the file adds back the CHECK it
// drops. A read that refuses the trigger leaves the drop a destructive one, and
// the command asks for --allow-destructive.
func TestSQLServerReportsBesideATriggerE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n int CONSTRAINT ck_n CHECK (n > 0))",
		"CREATE TRIGGER dbo.tr ON dbo.t WITH EXECUTE AS OWNER AFTER INSERT AS SELECT 1")
	migrations := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(migrations, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(migrations, "0000000001_again.up.sql"), []byte("ALTER TABLE dbo.t DROP CONSTRAINT ck_n;\nGO\n"+
		"ALTER TABLE dbo.t ADD CONSTRAINT ck_n CHECK (([n]>(0)));\nGO\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(migrations, "0000000001_again.down.sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)

	for _, args := range [][]string{{"schema", "stats"}, {"schema", "security"}, {"schema", "lineage"}} {
		reported := runPtahIn(c, append(args, "--db-url", database)...)
		c.Assert(reported.ExitCode, qt.Equals, 0, historyComment(reported))
	}
	applied := runPtahIn(c, "migrations", "up", "--db-url", database, "--migrations-dir", migrations)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
}

// TestSQLServerLintReplayBesideATriggerE2E lints a migration behind one that
// creates the trigger. The lint replays both on a dev database and reads it
// between them, to see that the second file adds back the CHECK it drops.
func TestSQLServerLintReplayBesideATriggerE2E(t *testing.T) {
	c := qt.New(t)
	migrations := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(migrations, 0o750), qt.IsNil)
	files := map[string]string{
		"0000000001_init.up.sql": sqlServerOwnerTrigger, "0000000001_init.down.sql": "DROP TABLE dbo.t;\n",
		"0000000002_again.up.sql":   "ALTER TABLE dbo.t DROP CONSTRAINT ck_n;\nGO\nALTER TABLE dbo.t ADD CONSTRAINT ck_n CHECK (([n]>(0)));\nGO\n",
		"0000000002_again.down.sql": "SELECT 1;\n",
	}
	for name, text := range files {
		c.Assert(os.WriteFile(filepath.Join(migrations, name), []byte(text), 0o600), qt.IsNil)
	}

	linted := runPtahIn(c, "migrations", "lint", "--migrations-dir", migrations, "--dialect", "sqlserver", "--dev-url", sqlServerTableOf(c), "--trust-replay-sql", "--latest", "1")

	c.Assert(linted.ExitCode, qt.Equals, 0, historyComment(linted))
	c.Assert(linted.Stdout, qt.Contains, "No lint findings.")
}
