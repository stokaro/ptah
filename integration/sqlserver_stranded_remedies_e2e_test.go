//go:build integration

package integration_test

import (
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// The stranded-history and stranded-ledger refusals each list remedies. These
// tests run the remedies the refusal tests do not, and read the rows back: a
// move into dbo keeps the records, so nothing runs again, and a fresh history
// or ledger in dbo applies everything again, as the refusal says.

// TestMigrationsSQLServerStrandedHistoryRemediesE2E keeps the history of an
// account whose default schema is app in app, through --migrations-schema, and
// runs one remedy. Moving the migration tables into dbo leaves nothing to
// apply; --migrations-schema dbo starts a new history and inserts the row
// again.
func TestMigrationsSQLServerStrandedHistoryRemediesE2E(t *testing.T) {
	tests := []struct {
		name   string
		admin  []string
		flags  []string
		rows   string
		tables string
	}{
		{
			name: "move the migration tables into dbo",
			admin: []string{
				"ALTER SCHEMA dbo TRANSFER app.schema_migrations",
				"ALTER SCHEMA dbo TRANSFER app.schema_migrations_log",
			},
			rows:   "1",
			tables: "dbo.schema_migrations,dbo.schema_migrations_log",
		},
		{
			name:   "start a new history with --migrations-schema dbo",
			flags:  []string{"--migrations-schema", "dbo"},
			rows:   "2",
			tables: "app.schema_migrations,app.schema_migrations_log,dbo.schema_migrations,dbo.schema_migrations_log",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dbURL := sqlServerRoleScratchDatabase(c)
			account := sqlServerAccount(c, dbURL, "app")
			dir := c.TempDir()
			writeFiles(c, dir, sqlServerAppMigrations)
			up := func(flags ...string) clirun.Result {
				return clirun.Run(c, clirun.Ptah, clirun.Options{Timeout: time.Minute},
					append([]string{"migrations", "up", "--db-url", account, "--migrations-dir", dir}, flags...)...)
			}
			kept := up("--migrations-schema", "app")
			c.Assert(kept.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", kept.Stdout, kept.Stderr))
			admin := connectDevDialect(c, dbURL)
			for _, statement := range test.admin {
				_, err := admin.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}

			got := up(test.flags...)

			c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
			c.Assert(heldColumns(c, dbURL, sqlServerAppRows), qt.Equals, test.rows)
			c.Assert(heldColumns(c, dbURL, sqlServerOwnTables), qt.Equals, test.tables)
		})
	}
}

// TestMigrateApplySQLServerReadsTheHistoryInDboBesideOneInAppE2E is the
// ptah-compat control: a history in app, through --revisions-schema, and one
// in dbo, as sa, whose run inserts the row again. The account then applies
// without a schema. dbo holds a history, so the run reads it and applies
// nothing.
func TestMigrateApplySQLServerReadsTheHistoryInDboBesideOneInAppE2E(t *testing.T) {
	c := qt.New(t)
	dbURL := sqlServerRoleScratchDatabase(c)
	account := sqlServerAccount(c, dbURL, "app")
	dir := c.TempDir()
	writeFiles(c, dir, map[string]string{
		"20260101000001_create.sql": sqlServerAppMigrations["1_create.up.sql"],
		"20260101000002_seed.sql":   sqlServerAppMigrations["2_seed.up.sql"],
	})
	dirURL := "file://" + filepath.ToSlash(dir)
	run := func(args ...string) clirun.Result {
		return clirun.Run(c, clirun.Compat, clirun.Options{Timeout: time.Minute}, args...)
	}

	hashed := run("migrate", "hash", "--dir", dirURL)
	inApp := run("migrate", "apply", "--url", account, "--dir", dirURL, "--revisions-schema", "app")
	inDbo := run("migrate", "apply", "--url", dbURL, "--dir", dirURL)
	unnamed := run("migrate", "apply", "--url", account, "--dir", dirURL)

	c.Assert(hashed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", hashed.Stdout, hashed.Stderr))
	c.Assert(inApp.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", inApp.Stdout, inApp.Stderr))
	c.Assert(inDbo.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", inDbo.Stdout, inDbo.Stderr))
	c.Assert(unnamed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", unnamed.Stdout, unnamed.Stderr))
	c.Assert(heldColumns(c, dbURL, sqlServerAppRows), qt.Equals, "2")
	c.Assert(heldColumns(c, dbURL, sqlServerOwnTables), qt.Equals, "app.atlas_schema_revisions,dbo.atlas_schema_revisions")
}

// TestSeedSQLServerStrandedLedgerRemediesE2E keeps the ledger of an account
// whose default schema is app in app, through schema=app, and runs one
// remedy. Moving the ledger into dbo skips the seed; schema=dbo starts a new
// ledger and applies the seed again.
func TestSeedSQLServerStrandedLedgerRemediesE2E(t *testing.T) {
	tests := []struct {
		name    string
		admin   []string
		suffix  string
		rows    string
		ledgers string
	}{
		{
			name:    "move the table into dbo",
			admin:   []string{"ALTER SCHEMA dbo TRANSFER app.schema_seeds"},
			rows:    "1",
			ledgers: "dbo.schema_seeds",
		},
		{
			name:    "start a new ledger with schema=dbo",
			suffix:  "&schema=dbo",
			rows:    "2",
			ledgers: "app.schema_seeds,dbo.schema_seeds",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dbURL, account, dir := sqlServerSeedTarget(c)
			seed := func(target string) clirun.Result {
				return clirun.Run(c, clirun.Ptah, clirun.Options{Timeout: time.Minute},
					"seed", "--db-url", target, "--seeds-dir", dir, "--env", "dev")
			}
			kept := seed(account + "&schema=app")
			c.Assert(kept.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", kept.Stdout, kept.Stderr))
			admin := connectDevDialect(c, dbURL)
			for _, statement := range test.admin {
				_, err := admin.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}

			got := seed(account + test.suffix)

			c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
			c.Assert(heldColumns(c, dbURL, sqlServerSeededRows), qt.Equals, test.rows)
			c.Assert(heldColumns(c, dbURL, sqlServerSeedLedgers), qt.Equals, test.ledgers)
		})
	}
}

// TestSeedSQLServerReadsAForeignTableInDboE2E keeps a ledger in app, through
// schema=app, and puts a table named like the ledger with none of its columns
// in dbo. dbo is where the run reads, so the run does not refuse with
// remedies that name the ledger in app; it reads the table in dbo and fails,
// the server naming every missing column the read names, and the seed is not
// applied again.
func TestSeedSQLServerReadsAForeignTableInDboE2E(t *testing.T) {
	c := qt.New(t)
	dbURL, account, dir := sqlServerSeedTarget(c)
	seed := func(target string) clirun.Result {
		return clirun.Run(c, clirun.Ptah, clirun.Options{Timeout: time.Minute},
			"seed", "--db-url", target, "--seeds-dir", dir, "--env", "dev")
	}
	kept := seed(account + "&schema=app")
	c.Assert(kept.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", kept.Stdout, kept.Stderr))
	_, err := connectDevDialect(c, dbURL).ExecContext(c.Context(), "CREATE TABLE dbo.schema_seeds (id INT NOT NULL)")
	c.Assert(err, qt.IsNil)

	got := seed(account)

	c.Assert(got.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
	c.Assert(got.Stderr, qt.Contains, "Invalid column name 'seed_path'")
	c.Assert(got.Stderr, qt.Contains, "Invalid column name 'checksum'")
	c.Assert(got.Stderr, qt.Contains, "Invalid column name 'applied_at'")
	c.Assert(got.Stderr, qt.Not(qt.Contains), "found seed ledger")
	c.Assert(heldColumns(c, dbURL, sqlServerSeededRows), qt.Equals, "1")
}
