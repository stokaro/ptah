package migrationreplay_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/migrationreplay"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// replayTxModeVacuum is a file with no directive that SQLite refuses inside a
// transaction, for VACUUM beside another statement.
const replayTxModeVacuum = "CREATE TABLE replay_tx_mode (id INTEGER PRIMARY KEY);\nVACUUM;\n"

// writeReplayTxModeDirectory writes an Atlas directory of files, keyed by
// file name, and returns it.
func writeReplayTxModeDirectory(c *qt.C, files map[string]string) string {
	c.Helper()
	dir := c.TempDir()
	for name, body := range files {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
	}
	return dir
}

// TestReplayInATxMode_HappyPath replays a file a transaction refuses with
// Options.TxMode none, which runs it as a migrations up run in that mode does:
// without a transaction.
func TestReplayInATxMode_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir := writeReplayTxModeDirectory(c, map[string]string{"1_vacuum.sql": replayTxModeVacuum})

	err := migrationreplay.Replay(t.Context(), migrationreplay.Options{
		Dir:       dir,
		DirFormat: migrationfile.DirFormatAtlas,
		DevURL:    "sqlite://" + filepath.Join(c.TempDir(), "dev.db"),
		TxMode:    migrator.MigrationTxModeNone,
	})

	c.Assert(err, qt.IsNil)
}

// TestReplayInATxMode_FailurePath replays directories a migrations up run in
// the given mode refuses. A refusal before the first statement names no
// migration, a failed statement names the migration it failed in, and a
// replay that would observe each version is refused before it starts, since a
// run in one mode replays the directory as a whole.
func TestReplayInATxMode_FailurePath(t *testing.T) {
	t.Run("a file a transaction refuses, tx-mode file", func(t *testing.T) {
		c := qt.New(t)
		dir := writeReplayTxModeDirectory(c, map[string]string{"1_vacuum.sql": replayTxModeVacuum})

		err := migrationreplay.Replay(t.Context(), migrationreplay.Options{
			Dir:       dir,
			DirFormat: migrationfile.DirFormatAtlas,
			DevURL:    "sqlite://" + filepath.Join(c.TempDir(), "dev.db"),
			TxMode:    migrator.MigrationTxModeFile,
		})

		c.Assert(err, qt.ErrorMatches, `(?s)1_vacuum\.sql cannot run inside a transaction: line 2 VACUUM is refused inside a transaction block.*`)
		_, named := errors.AsType[*migrationreplay.MigrationError](err)
		c.Assert(named, qt.IsFalse)
	})
	t.Run("a statement that fails in the second migration, tx-mode none", func(t *testing.T) {
		c := qt.New(t)
		dir := writeReplayTxModeDirectory(c, map[string]string{
			"1_create.sql": "CREATE TABLE replay_tx_mode (id INTEGER PRIMARY KEY);\n",
			"2_alter.sql":  "ALTER TABLE replay_tx_mode_missing ADD COLUMN name TEXT;\n",
		})

		err := migrationreplay.Replay(t.Context(), migrationreplay.Options{
			Dir:       dir,
			DirFormat: migrationfile.DirFormatAtlas,
			DevURL:    "sqlite://" + filepath.Join(c.TempDir(), "dev.db"),
			TxMode:    migrator.MigrationTxModeNone,
		})

		failure, named := errors.AsType[*migrationreplay.MigrationError](err)
		c.Assert(named, qt.IsTrue, qt.Commentf("%v", err))
		c.Assert(failure.Version, qt.Equals, int64(2))
		c.Assert(err, qt.ErrorMatches, `(?s)replay migration 2 on dev database: .*no such table: replay_tx_mode_missing.*`)
	})
	t.Run("a version observer beside a tx-mode", func(t *testing.T) {
		c := qt.New(t)
		dir := writeReplayTxModeDirectory(c, map[string]string{"1_vacuum.sql": replayTxModeVacuum})
		devDBPath := filepath.Join(c.TempDir(), "dev.db")
		observed := 0

		err := migrationreplay.Replay(t.Context(), migrationreplay.Options{
			Dir:       dir,
			DirFormat: migrationfile.DirFormatAtlas,
			DevURL:    "sqlite://" + devDBPath,
			TxMode:    migrator.MigrationTxModeNone,
			ObserveVersion: func(context.Context, *migrator.Migration, *dbschema.DatabaseConnection) error {
				observed++
				return nil
			},
		})

		c.Assert(err, qt.ErrorMatches, `replay migrations: a replay that answers for a run of migrations up observes no version`)
		c.Assert(observed, qt.Equals, 0)
	})
}
