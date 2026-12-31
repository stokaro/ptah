package migratedown_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/migratedown"
	"ptah.run/internal/cli/migrateup"
	"ptah.run/internal/migrationtest"
)

// A runner Ptah does not model is refused before the source is read and the
// database is opened, from the flag or from ptah.yaml, as `migrations up`
// refuses it: rolling a directory back as a tool runs it that Ptah cannot run
// is not something to fall back from. The directory here does not exist, so a
// refusal that came after the source would name the directory instead.
func TestMigrateDownCommand_RunnerRefusesAnUnknownTool(t *testing.T) {
	tests := []struct {
		name   string
		config string
		flags  []string
	}{
		{name: "the flag", flags: []string{"--runner", "goose"}},
		{name: "ptah.yaml", config: "migration:\n  runner: goose\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := filepath.Join(c.TempDir(), "missing")
			config := filepath.Join(c.TempDir(), "ptah.yaml")
			c.Assert(os.WriteFile(config, []byte(test.config), 0o600), qt.IsNil)
			database := filepath.Join(c.TempDir(), "ptah.db")
			cmd := migratedown.NewMigrateDownCommand()
			cmd.SetArgs(append([]string{"--config", config, "--migrations-dir", dir,
				"--db-url", atlasurl.SQLiteURLFromPath(database), "--confirm"}, test.flags...))

			err := cmd.Execute()

			c.Assert(err, qt.ErrorMatches, `invalid runner "goose": expected ptah or golang-migrate`)
			_, statErr := os.Stat(database)
			c.Assert(statErr, qt.ErrorIs, os.ErrNotExist)
		})
	}
}

// The runner is resolved before the command's early returns, so a malformed
// value is refused on an invocation that names neither a database nor a
// directory, and not only on one that reaches the rollback.
func TestMigrateDownCommand_RunnerIsRefusedBeforeTheEarlyReturns(t *testing.T) {
	c := qt.New(t)
	config := filepath.Join(c.TempDir(), "ptah.yaml")
	c.Assert(os.WriteFile(config, nil, 0o600), qt.IsNil)
	cmd := migratedown.NewMigrateDownCommand()
	cmd.SetArgs([]string{"--config", config, "--runner", "goose"})

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, `invalid runner "goose": expected ptah or golang-migrate`)
}

// SQLite's migrator reads no file's own transactions, so under the
// golang-migrate runner a down file keeps the transaction around it, and one
// that controls transaction state is refused before it runs, as an up file
// is. The table the file drops is still there, and the revision is still
// applied.
func TestMigrateDownCommand_GolangMigrateRunnerOnSQLiteKeepsTheTransactionAroundTheFile(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	dir := filepath.Join(root, "migrations")
	c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.up.sql"), []byte("CREATE TABLE t (id int);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.down.sql"), []byte("BEGIN;\nDROP TABLE t;\nCOMMIT;\n"), 0o600),
		qt.IsNil)
	dbPath := filepath.Join(root, "app.db")
	up := migrateup.NewMigrateUpCommand()
	var upOut bytes.Buffer
	up.SetOut(&upOut)
	up.SetErr(&upOut)
	up.SetArgs([]string{"--db-url", atlasurl.SQLiteURLFromPath(dbPath), "--migrations-dir", dir, "--runner", "golang-migrate"})
	c.Assert(up.Execute(), qt.IsNil, qt.Commentf("%s", upOut.String()))

	_, err := runDown("--db-url", atlasurl.SQLiteURLFromPath(dbPath), "--migrations-dir", dir, "--runner", "golang-migrate",
		"--target", "0", "--confirm")

	c.Assert(err, qt.ErrorMatches, `.*migration 1 cannot run tx-mode file down statement 1 because it controls transaction state.*`)
	c.Assert(tableCensus(c, dbPath), qt.DeepEquals, []string{"schema_migrations", "schema_migrations_log", "t"})
	c.Assert(migrationtest.CurrentVersion(c, dbPath), qt.Equals, int64(1))
}
