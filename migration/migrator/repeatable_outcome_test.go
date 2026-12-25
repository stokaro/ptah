package migrator_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/migration/migrator"
)

// repeatableRunID reads the run the row of identity names.
func repeatableRunID(c *qt.C, dbPath, identity string) string {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+dbPath)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	var runID string
	c.Assert(conn.QueryRowContext(c.Context(),
		"SELECT run_id FROM schema_migrations_repeatable WHERE identity = ?", identity).Scan(&runID), qt.IsNil)
	return runID
}

// upWhileAnotherRunWrites runs body as the repeatable migration user_names
// while another run executes write against the record after each of its
// statements, from a connection of its own.
func upWhileAnotherRunWrites(c *qt.C, dbPath, body, write string) error {
	c.Helper()
	other := openRepeatableConnection(c, dbPath)
	mig, err := migrator.NewFSMigrator(openRepeatableConnection(c, dbPath),
		repeatableFiles(map[string]string{"R__user_names.sql": body}),
		migrator.WithRepeatableMigrations(),
		migrator.WithStatementObserver(migrator.StatementObserverFunc(
			func(ctx context.Context, _ migrator.StatementEvent) error {
				_, err := other.ExecContext(ctx, write)
				return err
			},
		)))
	c.Assert(err, qt.IsNil)
	return mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{})
}

// What two runs did to the database at the same time, one of them without a
// transaction, no digest describes. The record keeps none, so the next plain
// run applies the file.
func TestRepeatableOutcome_HappyPath(t *testing.T) {
	const theirs = "UPDATE schema_migrations_repeatable SET run_id = 'another-run', attempt_checksum = 'h1:other'"
	bodies := []struct{ name, body string }{
		{name: "a body that succeeded", body: "-- +ptah no_transaction\n" + repeatableAuditUp},
		{name: "a body that failed", body: "-- +ptah no_transaction\n" + repeatableFailingUp},
	}
	others := []struct{ name, write string }{
		{name: "is still at work", write: theirs},
		{name: "applied its content", write: theirs + ", state = 'applied', checksum = 'h1:other'"},
	}
	for _, body := range bodies {
		for _, other := range others {
			t.Run(body.name+" beside a run that "+other.name+" is followed by a run of the file", func(t *testing.T) {
				c := qt.New(t)
				dbPath := filepath.Join(c.TempDir(), "app.db")
				_, err := runRepeatableUp(c, dbPath, repeatableFiles(nil), migrator.MigrateUpOptions{})
				c.Assert(err, qt.IsNil)
				err = upWhileAnotherRunWrites(c, dbPath, body.body, other.write)
				c.Assert(err, qt.ErrorIs, migrator.ErrRepeatableClaimLost)
				fixed := repeatableFiles(map[string]string{"R__user_names.sql": "-- +ptah no_transaction\n" + repeatableAuditUp})
				before := repeatableStatus(c, dbPath, fixed).Repeatables[0]

				plan, err := runRepeatableUp(c, dbPath, fixed, migrator.MigrateUpOptions{})

				c.Assert(err, qt.IsNil)
				c.Assert(before.State, qt.Equals, migrator.RepeatableStateChanged)
				c.Assert(before.AppliedChecksum, qt.Equals, "")
				c.Assert(before.AttemptChecksum, qt.Equals, "h1:other")
				c.Assert(plan.Repeatables, qt.HasLen, 1)
				c.Assert(plan.Repeatables[0].Reason, qt.Equals, migrator.RepeatableReasonChanged)
				c.Assert(repeatableStatus(c, dbPath, fixed).Repeatables[0].State, qt.Equals, migrator.RepeatableStateApplied)
			})
		}
	}

	// A run at work writes its digest when it ends. Taking its row makes that
	// write find another run, and that run ends as this one did.
	t.Run("the row of a run that is still at work is taken from it, and the row of a finished one is not", func(t *testing.T) {
		c := qt.New(t)
		running, applied := filepath.Join(c.TempDir(), "running.db"), filepath.Join(c.TempDir(), "applied.db")
		for _, dbPath := range []string{running, applied} {
			_, err := runRepeatableUp(c, dbPath, repeatableFiles(nil), migrator.MigrateUpOptions{})
			c.Assert(err, qt.IsNil)
		}

		c.Assert(upWhileAnotherRunWrites(c, running, bodies[0].body, others[0].write), qt.ErrorIs, migrator.ErrRepeatableClaimLost)
		c.Assert(upWhileAnotherRunWrites(c, applied, bodies[0].body, others[1].write), qt.ErrorIs, migrator.ErrRepeatableClaimLost)

		c.Assert(repeatableRunID(c, running, "user_names"), qt.Not(qt.Equals), "another-run")
		c.Assert(repeatableRunID(c, applied, "user_names"), qt.Equals, "another-run")
	})
}

func TestRepeatableOutcome_FailurePath(t *testing.T) {
	// The row describes the run that holds it. Another run claims it here
	// after the first statement of the body, from a connection of its own.
	tests := []struct {
		name string
		body string
		want string
	}{
		{
			name: "a body that succeeded",
			body: "-- +ptah no_transaction\n" + repeatableAuditUp,
			want: `(?s)repeatable migration user_names: whether it took effect is not known: .*run "another-run" holds the row; ` +
				`the body ran without a transaction, so what it did stays, and the next up run applies the file again`,
		},
		{
			name: "a body that failed",
			body: "-- +ptah no_transaction\n" + repeatableFailingUp,
			want: `(?s)repeatable migration user_names failed outside a transaction, .*near "THIS": syntax error.*` +
				`run "another-run" holds the row; .*the next up run applies the file again`,
		},
	}
	for _, test := range tests {
		t.Run(test.name+" says what the next run does", func(t *testing.T) {
			c := qt.New(t)
			dbPath := filepath.Join(c.TempDir(), "app.db")
			_, err := runRepeatableUp(c, dbPath, repeatableFiles(nil), migrator.MigrateUpOptions{})
			c.Assert(err, qt.IsNil)

			err = upWhileAnotherRunWrites(c, dbPath, test.body, "UPDATE schema_migrations_repeatable SET run_id = 'another-run'")

			c.Assert(err, qt.ErrorIs, migrator.ErrRepeatableClaimLost)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}

	// The failure of the other run is its own, and its record keeps it. The
	// next run needs --allow-dirty then, as after any failure.
	t.Run("the failure another run recorded stays", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		_, err := runRepeatableUp(c, dbPath, repeatableFiles(nil), migrator.MigrateUpOptions{})
		c.Assert(err, qt.IsNil)
		body := "-- +ptah no_transaction\n" + repeatableAuditUp

		err = upWhileAnotherRunWrites(c, dbPath, body,
			"UPDATE schema_migrations_repeatable SET run_id = 'another-run', state = 'failed', error = 'their failure'")

		c.Assert(err, qt.ErrorIs, migrator.ErrRepeatableClaimLost)
		record := repeatableStatus(c, dbPath, repeatableFiles(map[string]string{"R__user_names.sql": body})).Repeatables[0]
		c.Assert(record.State, qt.Equals, migrator.RepeatableStateFailed)
		c.Assert(record.Error, qt.Equals, "their failure")
	})

	// The record keeps the body the other run stored, and it no longer says
	// that this body is what the database holds.
	t.Run("a history with such a record is not replayed", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		_, err := runRepeatableUp(c, dbPath, repeatableFiles(nil), migrator.MigrateUpOptions{})
		c.Assert(err, qt.IsNil)
		body := "-- +ptah no_transaction\n" + repeatableAuditUp
		err = upWhileAnotherRunWrites(c, dbPath, body, "UPDATE schema_migrations_repeatable SET run_id = 'another-run', "+
			"state = 'applied', checksum = 'h1:other', body = 'theirs'")
		c.Assert(err, qt.ErrorIs, migrator.ErrRepeatableClaimLost)
		_, mig := openRepeatableMigrator(c, dbPath, repeatableFiles(map[string]string{"R__user_names.sql": body}))

		_, err = mig.AppliedHistory(c.Context())

		c.Assert(err, qt.ErrorAs, new(*migrator.UnreplayableHistoryError))
		c.Assert(err, qt.ErrorMatches, `(?s).*user_names.*two runs attempted it at the same time.*`)
	})

	// A transaction that holds the row's write rolls back with the body: the
	// view does not outlive a completion that found another run's row.
	t.Run("a body in a transaction is rolled back when its completion finds no row of its own", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		fsys := repeatableFiles(map[string]string{
			"R__user_names.sql": repeatableAuditUp + "UPDATE schema_migrations_repeatable SET run_id = 'another-run';\n",
		})

		_, err := runRepeatableUp(c, dbPath, fsys, migrator.MigrateUpOptions{})

		c.Assert(err, qt.ErrorIs, migrator.ErrRepeatableClaimLost)
		c.Assert(repeatableAudit(c, dbPath), qt.HasLen, 0)
		record := repeatableStatus(c, dbPath, fsys).Repeatables[0]
		c.Assert(record.State, qt.Equals, migrator.RepeatableStateRunning)
		c.Assert(record.AppliedChecksum, qt.Equals, "")
	})

	t.Run("the text of a failure is stored with bytes that are not UTF-8 escaped", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		fsys := repeatableFiles(map[string]string{
			"R__user_names.sql": "INSERT INTO missing_table VALUES ('\xff\xfe');\n",
		})

		_, err := runRepeatableUp(c, dbPath, fsys, migrator.MigrateUpOptions{})

		c.Assert(err, qt.ErrorAs, new(*migrator.RepeatableMigrationError))
		record := repeatableStatus(c, dbPath, fsys).Repeatables[0]
		c.Assert(record.State, qt.Equals, migrator.RepeatableStateFailed)
		c.Assert(record.Error, qt.Contains, `VALUES ('\xFF\xFE')`)
		c.Assert(strings.ToValidUTF8(record.Error, ""), qt.Equals, record.Error)
	})
}

// openRepeatableConnection connects to the SQLite database at dbPath for the
// rest of the test.
func openRepeatableConnection(c *qt.C, dbPath string) *dbschema.DatabaseConnection {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+dbPath)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	return conn
}
