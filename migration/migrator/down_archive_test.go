package migrator_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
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

// strayDownArchive is an archive with a down.sql section, which nothing runs in
// a file of a pair.
const strayDownArchive = "-- atlas:txtar\n\n-- migration.sql --\nCREATE TABLE t2 (id INTEGER);\n\n-- down.sql --\nDROP TABLE t2;\n"

// strayDownFiles is a directory whose second migration holds up and down.
func strayDownFiles(up, down string) fstest.MapFS {
	return fstest.MapFS{
		"0000000001_a.up.sql":   {Data: []byte("CREATE TABLE t1 (id INTEGER);\n")},
		"0000000001_a.down.sql": {Data: []byte("DROP TABLE t1;\n")},
		"0000000002_b.up.sql":   {Data: []byte(up)},
		"0000000002_b.down.sql": {Data: []byte(down)},
	}
}

// A pair of .up.sql and .down.sql files has its rollback in the second one. A
// down.sql section in either is refused before the run changes anything.
func TestMigrateUp_DownSectionInADirectionalFile_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		up, down string
		wantPath string
	}{
		{name: "in the up file", up: strayDownArchive, down: "DROP TABLE t2;", wantPath: "0000000002_b.up.sql"},
		{name: "in the down file", up: "CREATE TABLE t2 (id INTEGER);", down: strayDownArchive, wantPath: "0000000002_b.down.sql"},
	}
	for _, format := range []migrationfile.DirFormat{migrationfile.DirFormatPtah, migrationfile.DirFormatAtlas} {
		for _, test := range tests {
			t.Run(string(format)+", "+test.name, func(t *testing.T) {
				c := qt.New(t)
				conn := sqliteConnection(c, "stray.db")
				mig, err := migrator.NewFSMigrator(conn, strayDownFiles(test.up, test.down), migrator.WithMigrationDirFormat(format))
				c.Assert(err, qt.IsNil)

				err = mig.MigrateUp(c.Context())

				var stray *migrator.StrayDownSectionError
				c.Assert(err, qt.ErrorAs, &stray)
				c.Assert(stray.Path, qt.Equals, test.wantPath)
				c.Assert(err, qt.ErrorMatches,
					`.*invalid Atlas txtar migration `+test.wantPath+`: .* nothing runs this down.sql section; move its statements there`)
				c.Assert(createdTables(c, conn), qt.HasLen, 0)
			})
		}
	}
}

// strayDownHistory is a database at version 2 whose .up.sql file has a down.sql
// section, which a run would refuse: the row is set by hand.
func strayDownHistory(c *qt.C, fsys fstest.MapFS) (*migrator.Migrator, *dbschema.DatabaseConnection) {
	conn := sqliteConnection(c, "stray.db")
	mig, err := migrator.NewFSMigrator(conn, fsys)
	c.Assert(err, qt.IsNil)
	c.Assert(conn.SchemaWriter().ExecuteSQL(c.Context(), "CREATE TABLE t1 (id INTEGER)"), qt.IsNil)
	c.Assert(conn.SchemaWriter().ExecuteSQL(c.Context(), "CREATE TABLE t2 (id INTEGER)"), qt.IsNil)
	_, err = mig.SetRevision(c.Context(), 2)
	c.Assert(err, qt.IsNil)
	return mig, conn
}

// An applied file can no longer change, so its section stops neither a status
// nor the files after it.
func TestDownSectionInAnAppliedFile_HappyPath(t *testing.T) {
	c := qt.New(t)
	fsys := strayDownFiles(strayDownArchive, "DROP TABLE t2;")
	fsys["0000000003_c.up.sql"] = &fstest.MapFile{Data: []byte("CREATE TABLE t3 (id INTEGER);\n")}
	fsys["0000000003_c.down.sql"] = &fstest.MapFile{Data: []byte("DROP TABLE t3;\n")}
	mig, conn := strayDownHistory(c, fsys)

	status, err := mig.GetMigrationStatus(c.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(status.PendingMigrations, qt.DeepEquals, []int64{3})
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
	c.Assert(createdTables(c, conn), qt.DeepEquals, []string{"t1", "t2", "t3"})

	c.Assert(mig.MigrateDownTo(c.Context(), 1), qt.IsNil)
	c.Assert(createdTables(c, conn), qt.DeepEquals, []string{"t1"})
}

// The rollback runs the .down.sql file, so a section there is refused until its
// statements move.
func TestMigrateDown_DownSectionInADirectionalFile_FailurePath(t *testing.T) {
	c := qt.New(t)
	mig, conn := strayDownHistory(c, strayDownFiles("CREATE TABLE t2 (id INTEGER);", strayDownArchive))

	err := mig.MigrateDownTo(c.Context(), 0)

	var stray *migrator.StrayDownSectionError
	c.Assert(err, qt.ErrorAs, &stray)
	c.Assert(stray.Path, qt.Equals, "0000000002_b.down.sql")
	c.Assert(createdTables(c, conn), qt.DeepEquals, []string{"t1", "t2"})
}
