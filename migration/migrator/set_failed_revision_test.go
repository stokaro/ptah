package migrator_test

import (
	"maps"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/migrator"
)

// failingDirectory holds the versions 1 to 3, which create t1 to t3. The up
// file of 2 and the down file of 2 each stop at their second statement,
// outside a transaction.
var failingDirectory = fstest.MapFS{
	"0000000001_a.up.sql":   {Data: []byte("CREATE TABLE t1 (id INTEGER);\n")},
	"0000000001_a.down.sql": {Data: []byte("DROP TABLE t1;\n")},
	"0000000002_b.up.sql": {Data: []byte("-- +ptah no_transaction\nCREATE TABLE t2 (id INTEGER);\n" +
		"INSERT INTO missing VALUES (1);\n")},
	"0000000002_b.down.sql": {Data: []byte("-- +ptah no_transaction\nDROP TABLE t2;\nDROP TABLE missing;\n")},
	"0000000003_c.up.sql":   {Data: []byte("CREATE TABLE t3 (id INTEGER);\n")},
	"0000000003_c.down.sql": {Data: []byte("DROP TABLE t3;\n")},
}

// correctedDirectory is failingDirectory with an up file of 2 that succeeds.
func correctedDirectory() fstest.MapFS {
	corrected := maps.Clone(failingDirectory)
	corrected["0000000002_b.up.sql"] = &fstest.MapFile{Data: []byte("CREATE TABLE t2 (id INTEGER);\n")}
	return corrected
}

// A set declares every migration up to a version applied, the failed ones
// included. The run after it goes on from there, in either revision table.
func TestSetRevision_OverAFailedMigration_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		// after is the directory as it is when the revision is set.
		after fstest.MapFS
		// setTo is the version the set names, and want is what the up run after
		// it leaves.
		setTo int64
		want  []string
	}{
		{name: "up to the failed migration", after: failingDirectory, setTo: 2, want: []string{"t1", "t2", "t3"}},
		{name: "past the failed migration", after: failingDirectory, setTo: 3, want: []string{"t1", "t2"}},
		{name: "over a corrected file", after: correctedDirectory(), setTo: 2, want: []string{"t1", "t2", "t3"}},
	}
	for _, format := range repairRecordFormats {
		for _, test := range tests {
			t.Run(string(format)+", "+test.name, func(t *testing.T) {
				c := qt.New(t)
				conn := sqliteConnection(c, "set.db")
				failing, err := migrator.NewFSMigrator(conn, failingDirectory)
				c.Assert(err, qt.IsNil)
				c.Assert(failing.WithRevisionTableFormat(format).MigrateUp(c.Context()), qt.IsNotNil)
				mig, err := migrator.NewFSMigrator(conn, test.after)
				c.Assert(err, qt.IsNil)
				mig = mig.WithRevisionTableFormat(format)

				_, err = mig.SetRevision(c.Context(), test.setTo)

				c.Assert(err, qt.IsNil)
				status, err := mig.GetMigrationStatus(c.Context())
				c.Assert(err, qt.IsNil)
				c.Assert(status.CurrentVersion, qt.Equals, test.setTo)
				c.Assert(status.DirtyRevision, qt.IsNil)
				c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
				c.Assert(createdTables(c, conn), qt.DeepEquals, test.want)
			})
		}
	}
}

// A rollback that failed leaves its migration dirty as well, and a set
// settles that row too.
func TestSetRevision_OverAFailedRollback_HappyPath(t *testing.T) {
	for _, format := range repairRecordFormats {
		t.Run(string(format), func(t *testing.T) {
			c := qt.New(t)
			conn := sqliteConnection(c, "set.db")
			mig, err := migrator.NewFSMigrator(conn, correctedDirectory())
			c.Assert(err, qt.IsNil)
			mig = mig.WithRevisionTableFormat(format)
			c.Assert(mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{TargetVersion: 2}), qt.IsNil)
			c.Assert(mig.MigrateDownTo(c.Context(), 1), qt.IsNotNil)
			c.Assert(mig.RefuseDirtyRevision(c.Context()), qt.ErrorMatches, `migration 2 is dirty: .*`)

			_, err = mig.SetRevision(c.Context(), 2)

			c.Assert(err, qt.IsNil)
			c.Assert(mig.RefuseDirtyRevision(c.Context()), qt.IsNil)
			c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
			c.Assert(createdTables(c, conn), qt.DeepEquals, []string{"t1", "t3"})
		})
	}
}

// A rollback of a migration that a set declared applied can fail like any
// other, and its row is dirty then: the declaration was about the state before.
func TestMigrateDown_OverASetMigration_FailurePath(t *testing.T) {
	c := qt.New(t)
	conn := sqliteConnection(c, "set.db")
	mig, err := migrator.NewFSMigrator(conn, failingDirectory)
	c.Assert(err, qt.IsNil)
	mig = mig.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas)
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)
	_, err = mig.SetRevision(c.Context(), 2)
	c.Assert(err, qt.IsNil)

	err = mig.MigrateDownTo(c.Context(), 1)

	c.Assert(err, qt.ErrorMatches, `(?s)failed to revert migration 2: .*`)
	c.Assert(mig.RefuseDirtyRevision(c.Context()), qt.ErrorMatches, `migration 2 is dirty: .*`)
	c.Assert(mig.MigrateUp(c.Context()), qt.ErrorMatches, `migration 2 is dirty: .*`)
}
