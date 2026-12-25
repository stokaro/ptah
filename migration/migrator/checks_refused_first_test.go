package migrator_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/migrator"
)

// The wanted messages of the two mistakes a check directive can hold.
const (
	unknownKeyRefusal = `migration \d has invalid check directives: unknown \+ptah check key "bogus" .*`
	writesRefusal     = `(pre|post)-migration check x for migration \d could not run: check assertion must be a ` +
		`read-only SELECT statement \(assert: DELETE FROM t1\)`
)

// checkedDirectory holds the versions 1 and 2, which create t1 and t2, with a
// line above the statement of each file.
func checkedDirectory(up1, up2, down1, down2 string) fstest.MapFS {
	return fstest.MapFS{
		"0000000001_a.up.sql":   {Data: []byte(up1 + "\nCREATE TABLE t1 (id INTEGER);\n")},
		"0000000001_a.down.sql": {Data: []byte(down1 + "\nDROP TABLE t1;\n")},
		"0000000002_b.up.sql":   {Data: []byte(up2 + "\nCREATE TABLE t2 (id INTEGER);\n")},
		"0000000002_b.down.sql": {Data: []byte(down2 + "\nDROP TABLE t2;\n")},
	}
}

const (
	misspelledCheck    = `-- +ptah check name="x" bogus="1" assert="SELECT 1"`
	writingBefore      = `-- +ptah check name="x" assert="DELETE FROM t1"`
	writingAfter       = `-- +ptah check name="x" phase=after assert="DELETE FROM t1"`
	checkThatNeverRuns = `-- +ptah check name="x" assert="SELECT 1 = 0"`
)

// A mistake in a check directive follows from the file alone, so a run reports
// it before it changes anything, the migrations before the file included.
func TestMigrateUp_InvalidCheckRefusedBeforeAnythingRuns_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		fsys    fstest.MapFS
		mode    migrator.MigrationTxMode
		dryRun  bool
		wantErr string
	}{
		{name: "misspelled key in the last file", fsys: checkedDirectory("", misspelledCheck, "", ""), wantErr: unknownKeyRefusal},
		{name: "misspelled key, dry run", fsys: checkedDirectory("", misspelledCheck, "", ""), dryRun: true, wantErr: unknownKeyRefusal},
		{name: "writing precondition in the last file", fsys: checkedDirectory("", writingBefore, "", ""), wantErr: writesRefusal},
		{name: "writing postcondition in the first file", fsys: checkedDirectory(writingAfter, "", "", ""), wantErr: writesRefusal},
		{name: "writing postcondition in the last file", fsys: checkedDirectory("", writingAfter, "", ""), wantErr: writesRefusal},
		{
			name: "writing postcondition, no transaction", fsys: checkedDirectory(writingAfter, "", "", ""),
			mode: migrator.MigrationTxModeNone, wantErr: writesRefusal,
		},
		{
			name: "writing postcondition, dry run", fsys: checkedDirectory(writingAfter, "", "", ""),
			dryRun: true, wantErr: writesRefusal,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := sqliteConnection(c, "checks.db")
			mig, err := migrator.NewFSMigrator(conn, test.fsys)
			c.Assert(err, qt.IsNil)
			conn.SchemaWriter().SetDryRun(test.dryRun)

			err = mig.WithTransactionMode(test.mode).MigrateUp(c.Context())

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(createdTables(c, conn), qt.HasLen, 0)
		})
	}
}

func TestMigrateDown_InvalidCheckRefusedBeforeAnythingRuns_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		fsys    fstest.MapFS
		dryRun  bool
		wantErr string
	}{
		{name: "misspelled key in the last file", fsys: checkedDirectory("", "", misspelledCheck, ""), wantErr: unknownKeyRefusal},
		{name: "writing precondition in the last file", fsys: checkedDirectory("", "", writingBefore, ""), wantErr: writesRefusal},
		{name: "writing postcondition in the first file", fsys: checkedDirectory("", "", "", writingAfter), wantErr: writesRefusal},
		{
			name: "writing postcondition, dry run", fsys: checkedDirectory("", "", "", writingAfter),
			dryRun: true, wantErr: writesRefusal,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := sqliteConnection(c, "checks.db")
			mig, err := migrator.NewFSMigrator(conn, test.fsys)
			c.Assert(err, qt.IsNil)
			c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
			conn.SchemaWriter().SetDryRun(test.dryRun)

			err = mig.MigrateDownTo(c.Context(), 0)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(createdTables(c, conn), qt.DeepEquals, []string{"t1", "t2"})
		})
	}
}

// A run that skips checks reads none of them.
func TestMigrateUp_InvalidCheckSkipped_HappyPath(t *testing.T) {
	c := qt.New(t)
	conn := sqliteConnection(c, "checks.db")
	mig, err := migrator.NewFSMigrator(conn, checkedDirectory(writingAfter, misspelledCheck, "", ""))
	c.Assert(err, qt.IsNil)

	c.Assert(mig.WithSkipChecks(true).MigrateUp(c.Context()), qt.IsNil)

	c.Assert(createdTables(c, conn), qt.DeepEquals, []string{"t1", "t2"})
}

// The assertion of a later file is judged by its text alone before the run:
// whether it holds is asked when its file runs, of the database the files
// before it left.
func TestMigrateUp_CheckIsEvaluatedInItsTurn_FailurePath(t *testing.T) {
	c := qt.New(t)
	conn := sqliteConnection(c, "checks.db")
	mig, err := migrator.NewFSMigrator(conn, checkedDirectory("", checkThatNeverRuns, "", ""))
	c.Assert(err, qt.IsNil)

	err = mig.MigrateUp(c.Context())

	c.Assert(err, qt.ErrorMatches, `.*pre-migration check x for migration 2 was not satisfied \(assert: SELECT 1 = 0\)`)
	c.Assert(createdTables(c, conn), qt.DeepEquals, []string{"t1"})
}
