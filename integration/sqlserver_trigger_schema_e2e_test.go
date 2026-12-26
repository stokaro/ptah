//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// A SQL Server trigger lives in the schema of its table, and the server looks
// a name written without a schema up in the login's default schema. These
// tests hold a trigger trx on app.t beside a trigger dbo.trx on another table,
// change the first, and read both back. sqlserver_view_trigger_e2e_test.go
// holds triggers of dbo alone, where the two names are one.

// namesakeTriggers is the two tables, and the trigger of dbo.
var namesakeTriggers = []string{
	"CREATE SCHEMA app",
	"CREATE TABLE app.t (id int NOT NULL CONSTRAINT pk_t PRIMARY KEY)",
	"CREATE TABLE dbo.z (id int NOT NULL CONSTRAINT pk_z PRIMARY KEY)",
	"CREATE TRIGGER dbo.trx ON dbo.z AFTER INSERT AS BEGIN SELECT 1; END",
}

const (
	namesakeTriggerOfApp        = "CREATE TRIGGER app.trx ON app.t AFTER INSERT AS BEGIN SELECT 2; END"
	namesakeTriggerOfAppChanged = "CREATE TRIGGER app.trx ON app.t AFTER INSERT AS BEGIN SELECT 3; END"
)

// namesakeFile writes the schema app of the fixture and trigger, which may be
// empty.
func namesakeFile(c *qt.C, trigger string) string {
	c.Helper()
	return writeDeclaredSchemaFile(c, "schema.sql",
		"CREATE SCHEMA app;\nGO\n"+namesakeTriggers[1]+";\nGO\n"+trigger+"\nGO\n")
}

// trustedReplay lets the compatibility binary rehearse a plan that creates or
// drops a stored body on the dev database, which the test owns.
func trustedReplay(c *qt.C) clirun.Options {
	c.Helper()
	return clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), "PTAH_TRUST_REPLAY_SQL=1")}
}

// triggersOnSQLServer is each trigger as "schema.name ON schema.table: SELECT
// n", with the number its body selects.
func triggersOnSQLServer(c *qt.C, db *sql.DB) string {
	c.Helper()
	var held string
	c.Assert(db.QueryRowContext(c.Context(), `SELECT COALESCE(STRING_AGG(held, ', ') WITHIN GROUP (ORDER BY held), '') FROM (
			SELECT OBJECT_SCHEMA_NAME(object_id) + '.' + name + ' ON ' + OBJECT_SCHEMA_NAME(parent_id) + '.' + OBJECT_NAME(parent_id)
			+ ': ' + SUBSTRING(OBJECT_DEFINITION(object_id), CHARINDEX('SELECT', OBJECT_DEFINITION(object_id)), 8) AS held FROM sys.triggers) triggers`).Scan(&held), qt.IsNil)
	return held
}

// TestSchemaApplyDropsTheTriggerOfItsTableE2E removes app.trx from the file.
// DROP TRIGGER [trx] drops dbo.trx, which the selection leaves out, and keeps
// app.trx firing.
func TestSchemaApplyDropsTheTriggerOfItsTableE2E(t *testing.T) {
	for _, binary := range respelledPrograms {
		t.Run(binary.name, func(t *testing.T) {
			c := qt.New(t)
			database, db := declaredSQLServerDatabase(c)
			dev, _ := declaredSQLServerDatabase(c)
			declaredSQLServerExec(c, db, append(namesakeTriggers, namesakeTriggerOfApp)...)

			applied := clirun.Run(c, binary.program, trustedReplay(c),
				append(binary.args(database, dev, namesakeFile(c, "")), binary.schemas, "app")...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(triggersOnSQLServer(c, db), qt.Equals, "dbo.trx ON dbo.z: SELECT 1")
		})
	}
}

// TestSchemaApplyChangesTheTriggerOfItsTableE2E changes the body of app.trx.
// CREATE OR ALTER TRIGGER [trx] ON [app].[t] names dbo.trx, and the server
// refuses it because that trigger is on another table.
func TestSchemaApplyChangesTheTriggerOfItsTableE2E(t *testing.T) {
	for _, binary := range respelledPrograms {
		t.Run(binary.name, func(t *testing.T) {
			c := qt.New(t)
			database, db := declaredSQLServerDatabase(c)
			dev, _ := declaredSQLServerDatabase(c)
			declaredSQLServerExec(c, db, append(namesakeTriggers, namesakeTriggerOfApp)...)
			args := append(binary.args(database, dev, namesakeFile(c, namesakeTriggerOfAppChanged)), binary.schemas, "app")

			applied := clirun.Run(c, binary.program, trustedReplay(c), args...)
			held := triggersOnSQLServer(c, db)
			again := clirun.Run(c, binary.program, trustedReplay(c), args...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(held, qt.Equals, "app.trx ON app.t: SELECT 3, dbo.trx ON dbo.z: SELECT 1")
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made")
		})
	}
}

// TestMigrationsDownDropsTheTriggerOfItsTableE2E generates a migration that
// creates app.trx, applies it, and rolls it back. The down file drops the
// trigger the up file created.
func TestMigrationsDownDropsTheTriggerOfItsTableE2E(t *testing.T) {
	c := qt.New(t)
	database, db := declaredSQLServerDatabase(c)
	declaredSQLServerExec(c, db, namesakeTriggers...)
	dir := c.TempDir()
	run := func(args ...string) {
		got := runPtahIn(c, append([]string{"migrations"}, args...)...)
		c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
	}

	run("generate", "--db-url", database, "--schema-file", namesakeFile(c, namesakeTriggerOfApp), "--schemas", "app",
		"--migrations-dir", dir, "--name", "trigger")
	run("up", "--db-url", database, "--migrations-dir", dir)
	up := triggersOnSQLServer(c, db)
	run("down", "--db-url", database, "--migrations-dir", dir, "--target", "0", "--confirm")

	c.Assert(up, qt.Equals, "app.trx ON app.t: SELECT 2, dbo.trx ON dbo.z: SELECT 1")
	c.Assert(triggersOnSQLServer(c, db), qt.Equals, "dbo.trx ON dbo.z: SELECT 1")
	downs, err := filepath.Glob(filepath.Join(dir, "*.down.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(downs, qt.HasLen, 1)
	body, err := os.ReadFile(downs[0])
	c.Assert(err, qt.IsNil)
	c.Assert(string(body), qt.Contains, "[app].[trx]")
}
