//go:build integration

package migrator_test

import (
	"cmp"
	"context"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/sqlident"
	"ptah.run/migration/migrator"
)

// rowOf is the condition that selects the row of identity in the record.
func (r *repeatableEngineTarget) rowOf(identity string) string {
	return sqlident.Ident(r.engine.dialect, "identity") + " = '" + identity + "'"
}

// takeRow is the statement another run claims identity with, in the engine's
// own form of an update.
func (r *repeatableEngineTarget) takeRow(identity string) string {
	dialect, _ := platform.Lookup(r.engine.dialect)
	return strings.NewReplacer(
		"{table}", r.recordTable(),
		"{assignments}", "run_id = 'another-run', attempt_checksum = 'h1:other'",
		"{where}", r.rowOf(identity),
	).Replace(cmp.Or(dialect.RevisionTable.RepeatableUpdate, "UPDATE {table} SET {assignments} WHERE {where}"))
}

// repeatableClaim is what the record's row says of the run that holds it.
type repeatableClaim struct {
	RunID, State, AttemptChecksum string
}

// claim reads the claim the row of identity holds.
func (r *repeatableEngineTarget) claim(c *qt.C, identity string) repeatableClaim {
	c.Helper()
	var claim repeatableClaim
	c.Assert(r.conn.QueryRowContext(context.Background(),
		"SELECT run_id, state, attempt_checksum FROM "+r.recordTable()+" WHERE "+r.rowOf(identity)).
		Scan(&claim.RunID, &claim.State, &claim.AttemptChecksum), qt.IsNil)
	return claim
}

// upWhileAnotherRunTakes runs every pending migration of fsys while another
// run claims identity after each statement this run executes. The claim comes
// from another session and commits on its own, inside or outside this run's
// transaction.
func (r *repeatableEngineTarget) upWhileAnotherRunTakes(c *qt.C, fsys fstest.MapFS, identity string) error {
	c.Helper()
	mig := r.migrator(c, fsys, migrator.WithStatementObserver(migrator.StatementObserverFunc(
		func(ctx context.Context, _ migrator.StatementEvent) error {
			_, err := r.conn.ExecContext(ctx, r.takeRow(identity))
			return err
		},
	)))
	return mig.MigrateUpWithOptions(context.Background(), migrator.MigrateUpOptions{})
}

// A run that lost its claim while its body ran without a transaction leaves
// its work in the database, mixed with the other run's. The record names no
// applied content then, so the next plain run applies the file.
func TestRepeatableOutcomeOnEnginesLive_HappyPath(t *testing.T) {
	for _, engine := range repeatableNonAtomicEngines {
		t.Run(engine.name+": the run after a lost claim applies the file again", func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, engine)
			fsys := repeatableEngineMigrations(nil)
			c.Assert(r.up(c, fsys, migrator.MigrateUpOptions{}), qt.IsNil)
			writeRepeatable(fsys, "R__widget_ids.sql", engine.widgetIDs())
			err := r.upWhileAnotherRunTakes(c, fsys, "widget_ids")
			c.Assert(err, qt.ErrorIs, migrator.ErrRepeatableClaimLost)
			c.Assert(r.columns(c, "widget_ids"), qt.Equals, 1)
			lost := r.claim(c, "widget_ids")
			before := r.record(c, fsys, "widget_ids")
			writeRepeatable(fsys, "R__widget_ids.sql", engine.widerIDs())

			err = r.up(c, fsys, migrator.MigrateUpOptions{})

			c.Assert(err, qt.IsNil)
			c.Assert(lost.RunID, qt.Not(qt.Equals), "another-run")
			c.Assert(lost.AttemptChecksum, qt.Equals, "h1:other")
			c.Assert(before.State, qt.Equals, migrator.RepeatableStateChanged)
			c.Assert(before.AppliedChecksum, qt.Equals, "")
			c.Assert(r.columns(c, "widget_ids"), qt.Equals, 2)
			c.Assert(r.record(c, fsys, "widget_ids").State, qt.Equals, migrator.RepeatableStateApplied)
		})
	}
}

// The row describes the run that holds it. A run whose claim another run took
// while its body ran in a transaction leaves the row alone, whatever its own
// outcome was, and says that it lost the claim.
func TestRepeatableOutcomeOnEnginesLive_FailurePath(t *testing.T) {
	taken := repeatableClaim{RunID: "another-run", State: "running", AttemptChecksum: "h1:other"}
	for _, engine := range []repeatableEngine{repeatablePostgres, repeatableSQLServer} {
		t.Run(engine.name+": a completion after another run's claim leaves the row", func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, engine)
			fsys := repeatableEngineMigrations(nil)
			c.Assert(r.up(c, fsys, migrator.MigrateUpOptions{}), qt.IsNil)
			writeRepeatable(fsys, "R__widget_ids.sql", engine.widgetIDs())

			err := r.upWhileAnotherRunTakes(c, fsys, "widget_ids")

			c.Assert(err, qt.ErrorIs, migrator.ErrRepeatableClaimLost)
			c.Assert(r.claim(c, "widget_ids"), qt.DeepEquals, taken)
			c.Assert(r.record(c, fsys, "widget_ids").AppliedChecksum, qt.Equals, "")
			c.Assert(r.columns(c, "widget_ids"), qt.Equals, 0)
		})

		t.Run(engine.name+": a failure after another run's claim leaves the row", func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, engine)
			fsys := repeatableEngineMigrations(nil)
			c.Assert(r.up(c, fsys, migrator.MigrateUpOptions{}), qt.IsNil)
			writeRepeatable(fsys, "R__partial.sql", repeatableEnginesFailing)

			err := r.upWhileAnotherRunTakes(c, fsys, "partial")

			c.Assert(err, qt.ErrorIs, migrator.ErrRepeatableClaimLost)
			c.Assert(err, qt.ErrorMatches, `(?s).*missing_table.*run "another-run" holds the row`)
			c.Assert(r.claim(c, "partial"), qt.DeepEquals, taken)
		})
	}

	for _, engine := range repeatableEngines {
		// The error a server gives for a statement quotes it, so the text to
		// record holds the bytes of the file. A record that refused them
		// would keep the row running over an outcome that is known.
		t.Run(engine.name+": the failure of a body that is not UTF-8 is recorded", func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, engine)
			fsys := repeatableEngineMigrations(map[string]string{
				"R__legacy.sql": "INSERT INTO missing_table VALUES ('\xff\xfe');\n",
			})

			err := r.up(c, fsys, migrator.MigrateUpOptions{})

			c.Assert(err, qt.ErrorAs, new(*migrator.RepeatableMigrationError))
			record := r.record(c, fsys, "legacy")
			c.Assert(record.State, qt.Equals, migrator.RepeatableStateFailed)
			c.Assert(record.Error, qt.Contains, `VALUES ('\xFF\xFE')`)
		})
	}
}
