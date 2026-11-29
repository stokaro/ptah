//go:build integration

package integration_test

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// The tag table sits beside the history. An account whose default schema is
// app keeps both there, through --migrations-schema app, and a run that names
// no schema reads dbo. A tag lookup there reads an absent tag table, so a
// rollback by tag would report the tag as not found and a listing would
// report none. Each refuses with the stranded-history refusal instead, before
// it reads or writes a tag.

// sqlServerTagTables lists the tag tables in every schema.
const sqlServerTagTables = `SELECT ISNULL(STRING_AGG(CONVERT(nvarchar(max), SCHEMA_NAME(schema_id) + N'.' + name), N','), N'')
	FROM sys.tables
	WHERE name = N'ptah_migration_tags'`

// TestMigrationsSQLServerTagRefusesAHistoryInTheAccountsSchemaE2E tags version
// 1 of a history kept in app and runs each tag operation without the schema.
// Each is refused with the history refusal, nothing is rolled back, and no
// table appears in dbo.
func TestMigrationsSQLServerTagRefusesAHistoryInTheAccountsSchemaE2E(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "a rollback by tag", args: []string{"migrations", "down", "--to-tag", "v1", "--confirm", "--migrations-dir", "{dir}"}},
		{name: "a tag listing", args: []string{"migrations", "tag"}},
		{name: "a tag removal", args: []string{"migrations", "tag", "v1", "--delete"}},
		{name: "a tag recording", args: []string{"migrations", "tag", "v2", "--version", "2"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dbURL := sqlServerRoleScratchDatabase(c)
			account := sqlServerAccount(c, dbURL, "app")
			dir := c.TempDir()
			writeFiles(c, dir, sqlServerAppMigrations)
			run := func(args ...string) clirun.Result {
				return clirun.Run(c, clirun.Ptah, clirun.Options{Timeout: time.Minute}, append(args, "--db-url", account)...)
			}
			kept := run("migrations", "up", "--migrations-dir", dir, "--migrations-schema", "app")
			c.Assert(kept.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", kept.Stdout, kept.Stderr))
			tagged := run("migrations", "tag", "v1", "--version", "1", "--migrations-schema", "app")
			c.Assert(tagged.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", tagged.Stdout, tagged.Stderr))
			args := make([]string, 0, len(test.args))
			for _, arg := range test.args {
				args = append(args, strings.ReplaceAll(arg, "{dir}", dir))
			}

			got := run(args...)

			c.Assert(got.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
			c.Assert(got.Stderr, qt.Contains, `found revision table "schema_migrations" `+sqlServerStrandedHistory)
			c.Assert(got.Stderr, qt.Not(qt.Contains), "migration tag not found")
			c.Assert(heldColumns(c, dbURL, sqlServerAppRows), qt.Equals, "1")
			c.Assert(heldColumns(c, dbURL, sqlServerOwnTables), qt.Equals, "app.schema_migrations,app.schema_migrations_log")
			c.Assert(heldColumns(c, dbURL, sqlServerTagTables), qt.Equals, "app.ptah_migration_tags")
		})
	}
}

// TestMigrationsDownSQLServerResolvesATagBesideTheHistoryE2E is the control:
// the rollback that names app finds the tag there and rolls back to version 1,
// so the row migration 2 inserted is gone.
func TestMigrationsDownSQLServerResolvesATagBesideTheHistoryE2E(t *testing.T) {
	c := qt.New(t)
	dbURL := sqlServerRoleScratchDatabase(c)
	account := sqlServerAccount(c, dbURL, "app")
	dir := c.TempDir()
	writeFiles(c, dir, sqlServerAppMigrations)
	run := func(args ...string) clirun.Result {
		return clirun.Run(c, clirun.Ptah, clirun.Options{Timeout: time.Minute},
			append(args, "--db-url", account, "--migrations-schema", "app")...)
	}
	kept := run("migrations", "up", "--migrations-dir", dir)
	c.Assert(kept.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", kept.Stdout, kept.Stderr))
	tagged := run("migrations", "tag", "v1", "--version", "1")
	c.Assert(tagged.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", tagged.Stdout, tagged.Stderr))

	got := run("migrations", "down", "--to-tag", "v1", "--confirm", "--migrations-dir", dir)

	c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
	c.Assert(heldColumns(c, dbURL, sqlServerAppRows), qt.Equals, "0")
}

// TestMigrateDownSQLServerRefusesAHistoryInTheAccountsSchemaE2E is the
// rollback by tag through ptah-compat migrate down, with the Atlas revision
// table and the tag kept in app. The refusal names --revisions-schema, and
// nothing is rolled back.
func TestMigrateDownSQLServerRefusesAHistoryInTheAccountsSchemaE2E(t *testing.T) {
	c := qt.New(t)
	dbURL := sqlServerRoleScratchDatabase(c)
	account := sqlServerAccount(c, dbURL, "app")
	dir := c.TempDir()
	writeFiles(c, dir, map[string]string{
		"20260101000001_create.sql": sqlServerAppMigrations["1_create.up.sql"],
		"20260101000002_seed.sql":   sqlServerAppMigrations["2_seed.up.sql"],
	})
	dirURL := "file://" + filepath.ToSlash(dir)
	compat := func(args ...string) clirun.Result {
		return clirun.Run(c, clirun.Compat, clirun.Options{Timeout: time.Minute}, args...)
	}
	hashed := compat("migrate", "hash", "--dir", dirURL)
	c.Assert(hashed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", hashed.Stdout, hashed.Stderr))
	kept := compat("migrate", "apply", "--url", account, "--dir", dirURL, "--revisions-schema", "app")
	c.Assert(kept.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", kept.Stdout, kept.Stderr))
	tagged := clirun.Run(c, clirun.Ptah, clirun.Options{Timeout: time.Minute}, "migrations", "tag", "v1",
		"--version", "20260101000001", "--revision-format", "atlas", "--migrations-schema", "app", "--db-url", account)
	c.Assert(tagged.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", tagged.Stdout, tagged.Stderr))

	got := compat("migrate", "down", "--to-tag", "v1", "--url", account, "--dir", dirURL)

	c.Assert(got.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
	c.Assert(got.Stderr, qt.Contains, `found revision table "atlas_schema_revisions" `+sqlServerStrandedRevisions)
	c.Assert(got.Stderr, qt.Not(qt.Contains), "--migrations-schema")
	c.Assert(heldColumns(c, dbURL, sqlServerAppRows), qt.Equals, "1")
}
