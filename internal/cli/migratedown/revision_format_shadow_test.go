package migratedown_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/migratedown"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// --shadow-db replays the directory in the revision table layout the run names.
// Under --revision-format atlas that keeps the version R an Atlas directory's
// R__view.sql carries, which Ptah's layout refuses, so the rehearsal and the
// --plan derivation both accept the history the target holds.
func TestMigrateDownShadowDB_HappyPathKeepsTheRunsRevisionFormat(t *testing.T) {
	for _, test := range []struct {
		name  string
		extra []string
	}{
		{name: "verified on the shadow database"},
		{name: "derived with --plan", extra: []string{"--plan"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			for name, body := range map[string]string{
				"1_a.sql":     "CREATE TABLE a (id INTEGER PRIMARY KEY);\n",
				"R__view.sql": "-- atlas:txtar\n\n-- migration.sql --\nCREATE VIEW v AS SELECT 1 AS one;\n\n-- down.sql --\nDROP VIEW v;\n",
			} {
				c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
			}
			dbURL := atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "atlas.db"))
			conn, err := dbschema.ConnectToDatabase(c.Context(), dbURL)
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
			mig, err := migrator.NewFSMigrator(conn, os.DirFS(dir), migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas))
			c.Assert(err, qt.IsNil)
			mig = mig.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas)
			c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)

			cmd := migratedown.NewMigrateDownCommand()
			resetMigrateDownCommandForTest(c, cmd)
			cmd.SetArgs(append([]string{
				"--db-url", dbURL,
				"--migrations-dir", dir,
				"--dir-format", "atlas",
				"--revision-format", "atlas",
				"--target", "1",
				"--shadow-db", atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "shadow.db")),
				"--confirm",
			}, test.extra...))
			out, err := captureStdIO(c, "", cmd.Execute)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			status, err := mig.GetMigrationStatus(c.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(status.CurrentVersion, qt.Equals, int64(1))
			var views int
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT count(*) FROM sqlite_master WHERE type = 'view'").Scan(&views), qt.IsNil)
			c.Assert(views, qt.Equals, 0)
		})
	}
}
