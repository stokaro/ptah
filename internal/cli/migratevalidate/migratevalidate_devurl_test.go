package migratevalidate_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/migratevalidate"
	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
)

func TestMigrateValidate_DevURLReplaysAtlasMigration(t *testing.T) {
	c := qt.New(t)
	migrationsDir := t.TempDir()
	devDBPath := filepath.Join(t.TempDir(), "dev.db")
	writeAtlasMigration(c, migrationsDir, "1_create_native_validate_table.sql",
		"CREATE TABLE native_validate_dev_url (id INTEGER PRIMARY KEY);\n")

	stdout, _, err := executeValidate(
		"--dir", migrationsDir,
		"--dir-format", "atlas",
		"--dev-url", "sqlite://"+devDBPath,
	)

	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, "OK: migrations directory matches atlas.sum")
	c.Assert(stdout, qt.Contains, "OK: migration SQL validated on dev database")
	assertSQLiteTableCount(c, devDBPath, "native_validate_dev_url", 0)
}

func TestMigrateValidate_DevURLFailureExitsTwo(t *testing.T) {
	c := qt.New(t)
	migrationsDir := t.TempDir()
	devDBPath := filepath.Join(t.TempDir(), "dev.db")
	writeAtlasMigration(c, migrationsDir, "1_bad_statement.sql",
		"INSERT INTO missing_native_validate_table (id) VALUES (1);\n")

	_, stderr, err := executeValidate(
		"--dir", migrationsDir,
		"--dir-format", "atlas",
		"--dev-url", "sqlite://"+devDBPath,
	)

	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "error validating migration SQL on dev database")
}

func TestMigrateValidate_DevURLReplaysCheckDirectiveMigration(t *testing.T) {
	c := qt.New(t)
	migrationsDir := t.TempDir()
	devDBPath := filepath.Join(t.TempDir(), "dev.db")
	write := func(name, content string) {
		c.Assert(os.WriteFile(filepath.Join(migrationsDir, name), []byte(content), 0o600), qt.IsNil)
	}
	write("0000000001_init.up.sql", "CREATE TABLE users (id INTEGER PRIMARY KEY);\n")
	write("0000000001_init.down.sql", "DROP TABLE users;\n")
	// The documented pre-migration check syntax (docs/pre-migration-checks.md)
	// must load and replay from a real file; the directive once failed loading
	// with `invalid +ptah directive "check"`.
	write("0000000002_drop_users.up.sql",
		`-- +ptah check name="users_empty" assert="SELECT count(*) = 0 FROM users" on_fail=abort`+"\nDROP TABLE users;\n")
	write("0000000002_drop_users.down.sql", "CREATE TABLE users (id INTEGER PRIMARY KEY);\n")
	_, err := migratesum.Write(migrationsDir)
	c.Assert(err, qt.IsNil)

	stdout, stderr, err := executeValidate(
		"--dir", migrationsDir,
		"--dev-url", "sqlite://"+devDBPath,
	)

	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
	c.Assert(stdout, qt.Contains, "OK: migrations directory matches ptah.sum")
	c.Assert(stdout, qt.Contains, "OK: migration SQL validated on dev database")
	// The replay ran both migrations: users was created empty, migration 2's
	// check passed, and the guarded DROP TABLE applied.
	assertSQLiteTableCount(c, devDBPath, "users", 0)
}

func TestMigrateValidate_DriftSkipsDevURL(t *testing.T) {
	c := qt.New(t)
	migrationsDir := t.TempDir()
	writeAtlasMigration(c, migrationsDir, "1_create_native_validate_table.sql",
		"CREATE TABLE native_validate_drift (id INTEGER PRIMARY KEY);\n")
	c.Assert(os.WriteFile(filepath.Join(migrationsDir, "1_create_native_validate_table.sql"),
		[]byte("CREATE TABLE native_validate_drift (id TEXT);\n"), 0o600), qt.IsNil)

	_, stderr, err := executeValidate(
		"--dir", migrationsDir,
		"--dir-format", "atlas",
		"--dev-url", "unsupported://must-not-connect",
	)

	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)
	c.Assert(stderr, qt.Contains, "changed: 1_create_native_validate_table.sql")
	c.Assert(stderr, qt.Not(qt.Contains), "unsupported database dialect")
}

func executeValidate(args ...string) (stdout, stderr string, err error) {
	cmd := migratevalidate.NewMigrateValidateCommand()
	var out bytes.Buffer
	var errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(args)
	err = cmd.Execute()
	return out.String(), errOut.String(), err
}

func writeAtlasMigration(c *qt.C, dir, name, sql string) {
	c.Helper()
	c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(sql), 0o600), qt.IsNil)
	_, err := migratesum.WriteWithFormat(dir, migrationfile.DirFormatAtlas)
	c.Assert(err, qt.IsNil)
}

func assertSQLiteTableCount(c *qt.C, dbPath, table string, want int) {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(context.Background(), "sqlite://"+dbPath)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	var count int
	err = conn.QueryRowContext(
		context.Background(),
		"SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?",
		table,
	).Scan(&count)
	c.Assert(err, qt.IsNil)
	c.Assert(count, qt.Equals, want)
}

// validateVacuumSQL is a file with no directive that SQLite refuses inside a
// transaction, for VACUUM beside another statement.
const validateVacuumSQL = "CREATE TABLE native_validate_vacuum (id INTEGER PRIMARY KEY);\nVACUUM;\n"

// TestMigrateValidate_DevURLAnswersForTheTxMode_HappyPath validates a file a
// transaction refuses in tx-mode none, where migrations up applies it without
// a transaction.
func TestMigrateValidate_DevURLAnswersForTheTxMode_HappyPath(t *testing.T) {
	c := qt.New(t)
	migrationsDir := t.TempDir()
	devDBPath := filepath.Join(t.TempDir(), "dev.db")
	writeAtlasMigration(c, migrationsDir, "1_vacuum.sql", validateVacuumSQL)

	stdout, _, err := executeValidate(
		"--dir", migrationsDir,
		"--dir-format", "atlas",
		"--dev-url", "sqlite://"+devDBPath,
		"--tx-mode", "none",
	)

	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, "OK: migration SQL validated on dev database")
}

// TestMigrateValidate_DevURLAnswersForTheTxMode_FailurePath validates the
// same file in the default tx-mode, file, where migrations up refuses it, and
// a malformed mode, which is refused before the directory is read.
func TestMigrateValidate_DevURLAnswersForTheTxMode_FailurePath(t *testing.T) {
	t.Run("the default tx-mode", func(t *testing.T) {
		c := qt.New(t)
		migrationsDir := t.TempDir()
		devDBPath := filepath.Join(t.TempDir(), "dev.db")
		writeAtlasMigration(c, migrationsDir, "1_vacuum.sql", validateVacuumSQL)

		stdout, stderr, err := executeValidate(
			"--dir", migrationsDir,
			"--dir-format", "atlas",
			"--dev-url", "sqlite://"+devDBPath,
		)

		c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
		c.Assert(stderr, qt.Contains, "tx-mode file runs migration 1 in a transaction, which refuses it; "+
			"run it in tx-mode none, or give the file the directive `-- atlas:txmode none`: ")
		c.Assert(stdout, qt.Not(qt.Contains), "OK: migration SQL validated on dev database")
	})
	t.Run("a malformed tx-mode", func(t *testing.T) {
		c := qt.New(t)

		_, stderr, err := executeValidate("--dir", filepath.Join(t.TempDir(), "missing"), "--tx-mode", "bogus")

		c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
		c.Assert(stderr, qt.Contains, `invalid tx-mode "bogus": expected file, all, or none`)
	})
}
