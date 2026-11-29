package migratetests_test

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
)

// TestCompatCommand_MigrateDownDevURLKeepsANonNumericVersion rolls an Atlas
// directory back from the version R, which R__view.sql carries, with --dev-url.
// The dev replay records its history in Atlas's revision table, as the target
// run does, so it keeps the version R; Ptah's table records numbers and refuses
// it, which refused a rollback the target accepts. A run without --format
// forwards to the native rollback and a run with it plans the rollback itself,
// so each replays on its own path.
func TestCompatCommand_MigrateDownDevURLKeepsANonNumericVersion(t *testing.T) {
	for _, test := range []struct {
		name  string
		extra []string
	}{
		{name: "the forwarded rollback"},
		{name: "the --format rollback", extra: []string{"--format", "{{ len .Reverted }}"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			migrationsDir := filepath.Join(root, "migrations")
			c.Assert(os.MkdirAll(migrationsDir, 0o755), qt.IsNil)
			for name, body := range map[string]string{
				"20260101000001_create.sql": "CREATE TABLE notes (id INTEGER PRIMARY KEY);\n",
				"R__view.sql":               "-- atlas:txtar\n\n-- migration.sql --\nCREATE VIEW v AS SELECT 1 AS one;\n\n-- down.sql --\nDROP VIEW v;\n",
			} {
				c.Assert(os.WriteFile(filepath.Join(migrationsDir, name), []byte(body), 0o600), qt.IsNil)
			}
			_, err := migratesum.WriteWithFormat(migrationsDir, migrationfile.DirFormatAtlas)
			c.Assert(err, qt.IsNil)
			dbPath := filepath.Join(root, "target.db")
			run := func(args ...string) error {
				cmd := atlas.NewCompatCommandWithPolicy("atlas", atlascompatpolicy.Full())
				cmd.SetOut(new(bytes.Buffer))
				cmd.SetErr(new(bytes.Buffer))
				cmd.SetArgs(slices.Concat(args, []string{"--url", atlasurl.SQLiteURLFromPath(dbPath), "--dir", "file://" + migrationsDir}))
				return cmd.Execute()
			}
			c.Assert(run("migrate", "apply"), qt.IsNil)
			c.Assert(cleanGateSQLiteObjects(c, dbPath), qt.DeepEquals, []string{"atlas_schema_revisions", "notes", "v"})

			err = run(slices.Concat([]string{"migrate", "down", "--dev-url", atlasurl.SQLiteURLFromPath(filepath.Join(root, "dev.db"))}, test.extra)...)

			c.Assert(err, qt.IsNil)
			c.Assert(cleanGateSQLiteObjects(c, dbPath), qt.DeepEquals, []string{"atlas_schema_revisions", "notes"})
		})
	}
}
