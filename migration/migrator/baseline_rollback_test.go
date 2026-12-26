package migrator_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/migration/migrator"
)

// newBaselinedMigrator opens a database that holds t1 and t2, records them by
// a baseline at version 2 in an Atlas revision table, and applies version 10.
func newBaselinedMigrator(c *qt.C, fsys fstest.MapFS) (*dbschema.DatabaseConnection, *migrator.Migrator) {
	c.Helper()
	conn := sqliteConnection(c, "baseline.db")
	for _, statement := range []string{"CREATE TABLE t1 (id INTEGER)", "CREATE TABLE t2 (id INTEGER)"} {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil)
	}
	mig, err := migrator.NewFSMigrator(conn, fsys)
	c.Assert(err, qt.IsNil)
	mig = mig.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas)
	c.Assert(mig.Baseline(c.Context(), 2), qt.IsNil)
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
	c.Assert(createdTables(c, conn), qt.DeepEquals, []string{"t1", "t2", "t10"})
	return conn, mig
}

// One row of an Atlas history stands for every migration at or below the
// baseline. Rolling back past it would delete the only record of migrations
// whose objects stay, and the next up would run them again.
func TestMigrateDown_BelowABaseline_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		move   moveTo
		target int64
		dryRun bool
	}{
		{name: "MigrateDownTo, a covered version", move: (*migrator.Migrator).MigrateDownTo, target: 1},
		{name: "MigrateDownTo, nothing", move: (*migrator.Migrator).MigrateDownTo, target: 0},
		{name: "MigrateDownTo, dry run", move: (*migrator.Migrator).MigrateDownTo, target: 1, dryRun: true},
		{name: "MigrateTo, a covered version", move: (*migrator.Migrator).MigrateTo, target: 1},
		{name: "MigrateTo, nothing", move: (*migrator.Migrator).MigrateTo, target: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn, mig := newBaselinedMigrator(c, targetMigrations)
			conn.SchemaWriter().SetDryRun(test.dryRun)

			err := test.move(mig, c.Context(), test.target)

			var refusal *migrator.BaselineRollbackError
			c.Assert(err, qt.ErrorAs, &refusal)
			c.Assert(refusal.TargetVersion, qt.Equals, test.target)
			c.Assert(refusal.BaselineVersion, qt.Equals, int64(2))
			c.Assert(err, qt.ErrorMatches, `cannot roll back to version \d: it is below baseline 2, .*`)
			c.Assert(createdTables(c, conn), qt.DeepEquals, []string{"t1", "t2", "t10"})
			status, err := mig.GetMigrationStatus(c.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(status.CurrentVersion, qt.Equals, int64(10))
			c.Assert(status.PendingMigrations, qt.HasLen, 0)
		})
	}
}

func TestMigrateDown_BelowABaseline_HappyPath(t *testing.T) {
	t.Run("the baseline itself is a target", func(t *testing.T) {
		c := qt.New(t)
		conn, mig := newBaselinedMigrator(c, targetMigrations)

		c.Assert(mig.MigrateDownTo(c.Context(), 2), qt.IsNil)

		c.Assert(createdTables(c, conn), qt.DeepEquals, []string{"t1", "t2"})
		status, err := mig.GetMigrationStatus(c.Context())
		c.Assert(err, qt.IsNil)
		c.Assert(status.CurrentVersion, qt.Equals, int64(2))
	})

	// The way out the refusal names: a row for each covered migration.
	t.Run("covered migrations with a row each are rolled back one by one", func(t *testing.T) {
		c := qt.New(t)
		conn, mig := newBaselinedMigrator(c, targetMigrations)
		_, err := mig.SetRevision(c.Context(), 10)
		c.Assert(err, qt.IsNil)

		c.Assert(mig.MigrateDownTo(c.Context(), 1), qt.IsNil)

		c.Assert(createdTables(c, conn), qt.DeepEquals, []string{"t1"})
		status, err := mig.GetMigrationStatus(c.Context())
		c.Assert(err, qt.IsNil)
		c.Assert(status.CurrentVersion, qt.Equals, int64(1))
		c.Assert(status.PendingMigrations, qt.DeepEquals, []int64{2, 10})
	})

	t.Run("a baseline that covers no other migration rolls back", func(t *testing.T) {
		c := qt.New(t)
		conn, mig := newBaselinedMigrator(c, fstest.MapFS{
			"0000000002_b.up.sql":   targetMigrations["0000000002_b.up.sql"],
			"0000000002_b.down.sql": targetMigrations["0000000002_b.down.sql"],
			"0000000010_c.up.sql":   targetMigrations["0000000010_c.up.sql"],
			"0000000010_c.down.sql": targetMigrations["0000000010_c.down.sql"],
		})

		c.Assert(mig.MigrateDownTo(c.Context(), 0), qt.IsNil)

		c.Assert(createdTables(c, conn), qt.DeepEquals, []string{"t1"})
	})
}
