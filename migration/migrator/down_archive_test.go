package migrator_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// downArchive is a .down.sql file that is a txtar archive with a check.
func downArchive(assertion string) fstest.MapFS {
	return fstest.MapFS{
		"0000000001_a.up.sql": {Data: []byte("CREATE TABLE t1 (id INTEGER);\n")},
		"0000000001_a.down.sql": {Data: []byte("-- atlas:txtar\n\n-- checks.sql --\n" + assertion +
			"\n\n-- migration.sql --\nDROP TABLE t1;\n")},
	}
}

// A check file of a .down.sql archive guards the rollback, and only that.
func TestMigrateDown_ChecksOfADownArchive_FailurePath(t *testing.T) {
	for _, format := range []migrationfile.DirFormat{migrationfile.DirFormatPtah, migrationfile.DirFormatAtlas} {
		t.Run(string(format), func(t *testing.T) {
			c := qt.New(t)
			conn := sqliteConnection(c, "down.db")
			mig, err := migrator.NewFSMigrator(conn, downArchive("SELECT 1 = 0;"), migrator.WithMigrationDirFormat(format))
			c.Assert(err, qt.IsNil)
			c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)

			err = mig.MigrateDownTo(c.Context(), 0)

			c.Assert(err, qt.ErrorMatches,
				`.*pre-migration check checks.sql#1 for migration 1 was not satisfied \(assert: SELECT 1 = 0\)`)
			c.Assert(createdTables(c, conn), qt.DeepEquals, []string{"t1"})
		})
	}
}

func TestMigrateDown_ChecksOfADownArchive_HappyPath(t *testing.T) {
	c := qt.New(t)
	conn := sqliteConnection(c, "down.db")
	mig, err := migrator.NewFSMigrator(conn, downArchive("SELECT 1 = 1;"))
	c.Assert(err, qt.IsNil)
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)

	c.Assert(mig.MigrateDownTo(c.Context(), 0), qt.IsNil)

	c.Assert(createdTables(c, conn), qt.HasLen, 0)
}

// A pair of .up.sql and .down.sql files has its rollback in the second one. A
// down.sql section in either would be run by nothing.
func TestNewFSMigrator_DownSectionInADirectionalFile_FailurePath(t *testing.T) {
	const archive = "-- atlas:txtar\n\n-- migration.sql --\nSELECT 1;\n\n-- down.sql --\nDROP TABLE t1;\n"
	tests := []struct {
		name     string
		up, down string
		wantErr  string
	}{
		{
			name: "in the up file", up: archive, down: "SELECT 1;",
			wantErr: `.*invalid Atlas txtar migration 0000000001_a.up.sql: .* nothing runs this down.sql section; move its statements there`,
		},
		{
			name: "in the down file", up: "SELECT 1;", down: archive,
			wantErr: `.*invalid Atlas txtar migration 0000000001_a.down.sql: .* nothing runs this down.sql section; move its statements there`,
		},
	}
	for _, format := range []migrationfile.DirFormat{migrationfile.DirFormatPtah, migrationfile.DirFormatAtlas} {
		for _, test := range tests {
			t.Run(string(format)+", "+test.name, func(t *testing.T) {
				c := qt.New(t)

				_, err := migrator.NewFSMigrationProvider(fstest.MapFS{
					"0000000001_a.up.sql":   {Data: []byte(test.up)},
					"0000000001_a.down.sql": {Data: []byte(test.down)},
				}, migrator.WithMigrationDirFormat(format))

				c.Assert(err, qt.ErrorMatches, test.wantErr)
			})
		}
	}
}
