//go:build integration

package migrator_test

import (
	"context"
	"fmt"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/migrator"
)

// noCountSetting is one way SET NOCOUNT ON reaches the session a run records
// on. Every write of that session then reports zero rows.
type noCountSetting struct {
	name string
	// file is what a migration file starts with.
	file string
	// userOptions is the server option user options, which every new session
	// takes its settings from. 512 is NOCOUNT.
	userOptions int
}

var noCountSettings = []noCountSetting{
	{name: "the file sets it", file: "SET NOCOUNT ON;\nGO\n"},
	{name: "the server sets it for every session", userOptions: 512},
}

// apply gives the server the option for the rest of the test. The option
// belongs to the server, so no test that writes to it may run beside this one.
func (s noCountSetting) apply(c *qt.C) {
	c.Helper()
	admin, err := dbschema.ConnectToDatabase(context.Background(), dbtarget.URL(c, dbtarget.SQLServer))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(admin) })
	set := func(options int) error {
		_, err := admin.ExecContext(context.Background(),
			fmt.Sprintf("EXEC sp_configure 'user options', %d; RECONFIGURE", options))
		return err
	}
	c.Cleanup(func() { c.Check(set(0), qt.IsNil) })
	c.Assert(set(s.userOptions), qt.IsNil)
}

// SQL Server reports zero rows for every write under NOCOUNT. A record that
// was written reads as written there, whichever of its writes reports the zero.
func TestSQLServerNoCountLive_HappyPath(t *testing.T) {
	for _, setting := range noCountSettings {
		t.Run(setting.name+": a repeatable migration applies in its transaction", func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
			setting.apply(c)
			fsys := repeatableEngineMigrations(map[string]string{
				"R__widget_ids.sql": setting.file + repeatableSQLServer.widgetIDs(),
			})
			c.Assert(r.up(c, fsys, migrator.MigrateUpOptions{}), qt.IsNil)
			writeRepeatable(fsys, "R__widget_ids.sql", setting.file+repeatableSQLServer.widerIDs())

			err := r.up(c, fsys, migrator.MigrateUpOptions{})

			c.Assert(err, qt.IsNil)
			c.Assert(r.columns(c, "widget_ids"), qt.Equals, 2)
			record := r.record(c, fsys, "widget_ids")
			c.Assert(record.State, qt.Equals, migrator.RepeatableStateApplied)
			c.Assert(record.NoTransaction, qt.IsFalse)
		})

		t.Run(setting.name+": a repeatable migration applies without a transaction", func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
			setting.apply(c)
			fsys := repeatableEngineMigrations(map[string]string{
				"R__widget_ids.sql": "-- +ptah no_transaction\n" + setting.file + repeatableSQLServer.widgetIDs(),
			})

			err := r.up(c, fsys, migrator.MigrateUpOptions{})

			c.Assert(err, qt.IsNil)
			c.Assert(r.record(c, fsys, "widget_ids").State, qt.Equals, migrator.RepeatableStateApplied)
		})

		t.Run(setting.name+": a corrected versioned file finishes, and its row can be repaired and tagged", func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
			setting.apply(c)
			body := func(second string) fstest.MapFS {
				fsys := repeatableEngineMigrations(nil)
				writeRepeatable(fsys, "0000000002_rows.up.sql", "-- +ptah no_transaction\n"+setting.file+
					"INSERT INTO widgets (id) VALUES (1);\nGO\n"+second+"\n")
				writeRepeatable(fsys, "0000000002_rows.down.sql", "DELETE FROM widgets;\n")
				return fsys
			}
			broken, fixed := body("INSERT INTO widgets (id) VALUES ('x');"), body("INSERT INTO widgets (id) VALUES (2);")
			c.Assert(r.up(c, broken, migrator.MigrateUpOptions{}), qt.IsNotNil)
			mig := r.migrator(c, fixed)

			c.Assert(mig.MigrateUpWithOptions(context.Background(), migrator.MigrateUpOptions{AllowDirty: true}), qt.IsNil)
			c.Assert(mig.RepairMigration(context.Background(), migrator.RepairMigrationOptions{Version: 2, Force: true}), qt.IsNil)
			c.Assert(mig.RecordMigrationTag(context.Background(), "release", 2), qt.IsNil)
			c.Assert(mig.DeleteMigrationTag(context.Background(), "release"), qt.IsNil)

			var rows int
			c.Assert(r.conn.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM widgets").Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, 2)
			status, err := r.migrator(c, fixed).GetMigrationStatus(context.Background())
			c.Assert(err, qt.IsNil)
			c.Assert(status.CurrentVersion, qt.Equals, int64(2))
			c.Assert(status.HasPendingChanges, qt.IsFalse)
		})
	}
}

// The zero of NOCOUNT is not read as success either: a row that another run
// took is still found, and the transaction takes the body back.
func TestSQLServerNoCountLive_FailurePath(t *testing.T) {
	for _, setting := range noCountSettings {
		t.Run(setting.name+": a completion after another run's claim leaves the row", func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
			setting.apply(c)
			fsys := repeatableEngineMigrations(nil)
			c.Assert(r.up(c, fsys, migrator.MigrateUpOptions{}), qt.IsNil)
			writeRepeatable(fsys, "R__widget_ids.sql", setting.file+repeatableSQLServer.widgetIDs())

			err := r.upWhileAnotherRunTakes(c, fsys, "widget_ids")

			c.Assert(err, qt.ErrorIs, migrator.ErrRepeatableClaimLost)
			c.Assert(err, qt.ErrorMatches, `(?s).*run "another-run" holds the row`)
			c.Assert(r.claim(c, "widget_ids"), qt.DeepEquals,
				repeatableClaim{RunID: "another-run", State: "running", AttemptChecksum: "h1:other"})
			c.Assert(r.columns(c, "widget_ids"), qt.Equals, 0)
		})

		t.Run(setting.name+": a tag that does not exist is not reported deleted", func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
			setting.apply(c)
			fsys := repeatableEngineMigrations(nil)
			c.Assert(r.up(c, fsys, migrator.MigrateUpOptions{}), qt.IsNil)
			mig := r.migrator(c, fsys)
			c.Assert(mig.RecordMigrationTag(context.Background(), "release", 1), qt.IsNil)

			err := mig.DeleteMigrationTag(context.Background(), "another")

			c.Assert(err, qt.ErrorIs, migrator.ErrMigrationTagNotFound)
		})
	}
}
