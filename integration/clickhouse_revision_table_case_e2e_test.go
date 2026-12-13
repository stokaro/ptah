//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// userRevisionCaseTable is a user table whose name differs from the native
// revision table schema_migrations only in case.
const userRevisionCaseTable = "CREATE TABLE `Schema_Migrations` (`id` UInt64) ENGINE = MergeTree ORDER BY id"

// TestGenerateKeepsATableThatDiffersFromTheRevisionTableInCaseE2E plans, on a
// database that holds the user tables Schema_Migrations and Users, a schema
// that declares both and adds the table extra, and applies the plan.
// ClickHouse keeps table names apart by case, so Schema_Migrations is a table
// of the user's and not the revision table schema_migrations: the plan creates
// extra alone, the apply succeeds, and the database holds every table. Read as
// the revision table, Schema_Migrations is missing from the read, the plan
// creates it, and the apply fails because the table exists.
func TestGenerateKeepsATableThatDiffersFromTheRevisionTableInCaseE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			conn := connectDevDialect(c, database)
			rebuildExec(c, conn, userRevisionCaseTable, "CREATE TABLE `Users` (`id` UInt64) ENGINE = MergeTree ORDER BY id")
			inspected := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", database, "--format", "sql")
			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(inspected.Stdout+
				"\nCREATE TABLE `extra` (`id` UInt64) ENGINE = MergeTree ORDER BY id;\n"), 0o600), qt.IsNil)
			migrations := filepath.Join(c.TempDir(), "migrations")
			c.Assert(os.MkdirAll(migrations, 0o750), qt.IsNil)

			generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate",
				"--db-url", database, "--schema-file", schema, "--migrations-dir", migrations, "--name", "extra")
			ups, err := filepath.Glob(filepath.Join(migrations, "*.up.sql"))
			c.Assert(err, qt.IsNil)
			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", migrations)

			c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
			c.Assert(ups, qt.HasLen, 1)
			up, err := os.ReadFile(ups[0])
			c.Assert(err, qt.IsNil)
			c.Assert(string(up), qt.Contains, "CREATE TABLE `extra`")
			c.Assert(string(up), qt.Not(qt.Contains), "Schema_Migrations")
			c.Assert(string(up), qt.Not(qt.Contains), "CREATE TABLE `Users`")
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			rows, err := conn.QueryContext(c.Context(), "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name")
			c.Assert(err, qt.IsNil)
			var names []string
			for rows.Next() {
				var name string
				c.Assert(rows.Scan(&name), qt.IsNil)
				names = append(names, name)
			}
			c.Assert(rows.Err(), qt.IsNil)
			c.Assert(rows.Close(), qt.IsNil)
			c.Assert(slices.Contains(names, "extra"), qt.IsTrue, qt.Commentf("%v", names))
			c.Assert(slices.Contains(names, "Schema_Migrations"), qt.IsTrue, qt.Commentf("%v", names))
			c.Assert(slices.Contains(names, "schema_migrations"), qt.IsTrue, qt.Commentf("%v", names))
		})
	}
}

// TestDriftReadsATableThatDiffersFromTheRevisionTableInCaseE2E applies a
// history that creates the user table Schema_Migrations and asks migrations
// drift whether the database still holds what the history produces. The
// replay creates the table on the shadow database, and the target holds it
// beside the revision table schema_migrations, so the report finds no drift.
// Read as the revision table, the table is missing from the target and the
// report names it as drift.
func TestDriftReadsATableThatDiffersFromTheRevisionTableInCaseE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			admin := dbtarget.URL(c, test.engine)
			target := createdDevDialectDatabase(c, admin, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			shadow := createdDevDialectDatabase(c, admin, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			migrations := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(migrations, "0000000001_init.up.sql"), []byte(userRevisionCaseTable+";\n"), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(migrations, "0000000001_init.down.sql"), []byte("DROP TABLE `Schema_Migrations`;\n"), 0o600), qt.IsNil)

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", migrations)
			drift := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "drift",
				"--db-url", target, "--migrations-dir", migrations, "--shadow-db", shadow)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(drift.ExitCode, qt.Equals, 0, historyComment(drift))
			c.Assert(drift.Stdout, qt.Not(qt.Contains), "Schema_Migrations")
		})
	}
}

// TestCompatDiffReadsATableThatDiffersFromTheAtlasRevisionTableInCaseE2E runs
// compat migrate diff over a directory that creates the user table
// Atlas_Schema_Revisions, against a desired schema that declares it. The dev
// replay creates the table, and ClickHouse keeps it apart from the Atlas
// revision table atlas_schema_revisions, so the directory is in sync and no
// file is written. Read as the revision table, the table is missing from the
// replayed state and the diff writes a migration that creates it again. A
// compat schema inspect of the directory replays it the same way and prints
// the table. It runs on 26.11 alone: a compat dev database is cleaned only on a server that
// answers CHECK GRANT, which 24.10 does not.
func TestCompatDiffReadsATableThatDiffersFromTheAtlasRevisionTableInCaseE2E(t *testing.T) {
	c := qt.New(t)
	dev := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	table := "CREATE TABLE `Atlas_Schema_Revisions` (`id` UInt64) ENGINE = MergeTree ORDER BY id;\n"
	dir := writeHashedAtlasHistory(c, table)
	desired := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(desired, []byte(table), 0o600), qt.IsNil)

	got := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()}, "migrate", "diff",
		"--dir", "file://"+filepath.ToSlash(dir), "--to", "file://"+filepath.ToSlash(desired), "--dev-url", dev)
	files, err := filepath.Glob(filepath.Join(dir, "*.sql"))
	inspected := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()}, "schema", "inspect",
		"--url", "file://"+filepath.ToSlash(dir), "--dev-url", dev, "--format", "{{ sql . }}")

	c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
	c.Assert(got.Stdout, qt.Contains, "The migration directory is synced with the desired state")
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Contains, "CREATE TABLE `Atlas_Schema_Revisions`")
}
