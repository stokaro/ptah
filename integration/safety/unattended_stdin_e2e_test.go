//go:build integration

package safety_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/clirun"
)

// unattendedTimeout is how long a command that must not prompt may run with
// its standard input held open. Each finishes in well under a second on
// SQLite; one that read the input would wait for it until the timeout.
const unattendedTimeout = 30 * time.Second

// unattended runs target in dir with standard input held open and requires it
// to exit 0 before [unattendedTimeout].
func unattended(c *qt.C, target clirun.Target, dir string, args ...string) clirun.Result {
	c.Helper()
	got := clirun.Run(c, target, clirun.Options{Dir: dir, HoldStdin: true, Timeout: unattendedTimeout}, args...)
	c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("%v\nstdout:\n%s\nstderr:\n%s", args, got.Stdout, got.Stderr))
	return got
}

// catalogTables reads back the tables of the SQLite database at address,
// leaving out the ones Ptah keeps for itself.
func catalogTables(c *qt.C, address string) []string {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), address)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	rows, err := conn.QueryContext(c.Context(),
		"SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'ptah%' AND name NOT LIKE 'sqlite%' ORDER BY name")
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		tables = append(tables, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return tables
}

// TestUnattendedRunsDoNotReadStdinE2E runs each command that can prompt in the
// forms that must not, with standard input held open as a CI step or a wrapper
// that pipes into Ptah leaves it: schema apply with --auto-approve, with and
// without changes, and without it when nothing is to change, on both
// binaries; migrations up; and migrations down with --confirm, and without it
// when nothing is to roll back. Each exits without reading the input. The
// input is a pipe the test holds rather than a shell pipeline: a shell
// returns from `sleep 8 | ptah ...` once every command in it has exited, so
// its duration is the sleep's.
func TestUnattendedRunsDoNotReadStdinE2E(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	schema := schemaFile(c, "CREATE TABLE t (id INTEGER PRIMARY KEY)")
	native := "sqlite://" + filepath.ToSlash(filepath.Join(dir, "native.db"))
	compat := "sqlite://" + filepath.ToSlash(filepath.Join(dir, "compat.db"))
	desired := "file://" + filepath.ToSlash(schema)
	migrations := filepath.Join(dir, "migrations")
	c.Assert(os.MkdirAll(migrations, 0o755), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(migrations, "20240101000001_m.up.sql"), []byte("CREATE TABLE m (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(migrations, "20240101000001_m.down.sql"), []byte("DROP TABLE m;\n"), 0o600), qt.IsNil)
	versioned := "sqlite://" + filepath.ToSlash(filepath.Join(dir, "versioned.db"))
	synced := "Schema is synced, no changes to be made.\n"
	// The compatibility binary writes the community binary's sentence, which
	// ends without a period.
	compatSynced := "Schema is synced, no changes to be made\n"

	applied := unattended(c, clirun.Ptah, dir, "schema", "apply", "--db-url", native, "--schema-file", schema, "--auto-approve")
	approved := unattended(c, clirun.Ptah, dir, "schema", "apply", "--db-url", native, "--schema-file", schema, "--auto-approve")
	unprompted := unattended(c, clirun.Ptah, dir, "schema", "apply", "--db-url", native, "--schema-file", schema)
	compatApplied := unattended(c, clirun.Compat, dir, "schema", "apply", "--url", compat, "--to", desired, "--dev-url", "sqlite://dev?mode=memory", "--auto-approve")
	compatApproved := unattended(c, clirun.Compat, dir, "schema", "apply", "--url", compat, "--to", desired, "--dev-url", "sqlite://dev?mode=memory", "--auto-approve")
	compatUnprompted := unattended(c, clirun.Compat, dir, "schema", "apply", "--url", compat, "--to", desired, "--dev-url", "sqlite://dev?mode=memory")
	up := unattended(c, clirun.Ptah, dir, "migrations", "up", "--db-url", versioned, "--migrations-dir", migrations)
	upToDate := unattended(c, clirun.Ptah, dir, "migrations", "up", "--db-url", versioned, "--migrations-dir", migrations)
	down := unattended(c, clirun.Ptah, dir, "migrations", "down", "--db-url", versioned, "--migrations-dir", migrations, "--target", "0", "--confirm")
	nothingToRollBack := unattended(c, clirun.Ptah, dir, "migrations", "down", "--db-url", versioned, "--migrations-dir", migrations, "--target", "0")

	c.Assert(applied.Stdout, qt.Contains, "Schema apply completed successfully.\n")
	c.Assert(approved.Stdout, qt.Equals, synced)
	c.Assert(unprompted.Stdout, qt.Equals, synced)
	c.Assert(compatApplied.Stdout, qt.Contains, "Auto-approval enabled; applying schema changes.\n")
	c.Assert(compatApproved.Stdout, qt.Equals, compatSynced)
	c.Assert(compatUnprompted.Stdout, qt.Equals, compatSynced)
	c.Assert(up.Stderr, qt.Contains, "All migrations applied successfully")
	c.Assert(upToDate.Stderr, qt.Not(qt.Contains), "All migrations applied successfully")
	c.Assert(down.Stderr, qt.Contains, "All migrations rolled back successfully")
	c.Assert(nothingToRollBack.Stderr, qt.Not(qt.Contains), "All migrations rolled back successfully")
	c.Assert(catalogTables(c, native), qt.DeepEquals, []string{"t"})
	c.Assert(catalogTables(c, compat), qt.DeepEquals, []string{"t"})
}
