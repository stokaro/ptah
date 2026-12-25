//go:build integration

package migrator_test

import (
	"context"
	"fmt"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/migrator"
)

// A rollback outside a transaction puts the session's timeouts back after its
// last statement. When that fails, every down statement has committed, and the
// row has to say so: a count of zero says that the migration is still applied,
// and the repair Ptah then recommends records it applied over tables that are
// gone. The session ends here once the last down statement is recorded.
func TestMigrateDown_RestoreFailsAfterTheBodyCommittedLive(t *testing.T) {
	tests := []struct {
		engine repeatableEngine
		// session reads the id of the session that runs the body.
		session string
		// kill ends the session whose id it is given.
		kill string
	}{
		{engine: repeatablePostgres, session: "pg_backend_pid()", kill: "SELECT pg_terminate_backend(%d, 5000)"},
		{engine: repeatableMySQL, session: "CONNECTION_ID()", kill: "KILL %d"},
		{engine: repeatableMariaDB, session: "CONNECTION_ID()", kill: "KILL %d"},
	}
	for _, test := range tests {
		t.Run(test.engine.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, test.engine)
			fsys := fstest.MapFS{
				"0000000001_widgets.up.sql": {Data: []byte("CREATE TABLE widgets (id INTEGER PRIMARY KEY);\n")},
				"0000000001_widgets.down.sql": {Data: []byte("-- +ptah no_transaction\n-- +ptah lock_timeout=5s\n" +
					"DROP TABLE widgets;\nINSERT INTO body_session SELECT " + test.session + ";\n")},
			}
			_, err := r.conn.ExecContext(c.Context(), "CREATE TABLE body_session (id BIGINT)")
			c.Assert(err, qt.IsNil)
			c.Assert(r.up(c, fsys, migrator.MigrateUpOptions{}), qt.IsNil)
			endSession := func(ctx context.Context, _ migrator.StatementEvent) error {
				var session int64
				_ = r.conn.QueryRowContext(ctx, "SELECT COALESCE(MAX(id), 0) FROM body_session").Scan(&session)
				_, _ = r.conn.ExecContext(ctx, fmt.Sprintf(test.kill, session))
				return nil
			}

			err = r.migrator(c, fsys, migrator.WithStatementObserver(migrator.StatementObserverFunc(endSession))).
				MigrateDownTo(c.Context(), 0)

			c.Assert(err, qt.ErrorMatches, `(?s).*failed to restore timeouts.*`)
			status, err := r.migrator(c, fsys).GetMigrationStatus(c.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(status.DirtyRevision, qt.IsNotNil)
			c.Assert(status.DirtyRevision.Direction, qt.Equals, migrator.MigrationDirectionDown)
			c.Assert(status.DirtyRevision.Applied, qt.Equals, 2)
			c.Assert(status.DirtyRevision.Total, qt.Equals, 2)

			err = r.migrator(c, fsys).RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1})
			c.Assert(err, qt.IsNil)
			status, err = r.migrator(c, fsys).GetMigrationStatus(c.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(status.AppliedMigrations, qt.HasLen, 0)
			c.Assert(r.columns(c, "widgets"), qt.Equals, 0)
		})
	}
}
