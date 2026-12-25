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
			want: `(?s)repeatable migration user_names: whether it took effect is not known: .*run "another-run" holds the row`,
		},
		{
			name: "a body that failed",
			body: "-- +ptah no_transaction\n" + repeatableFailingUp,
			want: `(?s)repeatable migration user_names failed outside a transaction, .*near "THIS": syntax error.*run "another-run" holds the row`,
		},
	}
	for _, test := range tests {
		t.Run(test.name+" leaves the row another run claimed", func(t *testing.T) {
			c := qt.New(t)
			dbPath := filepath.Join(c.TempDir(), "app.db")
			_, err := runRepeatableUp(c, dbPath, repeatableFiles(nil), migrator.MigrateUpOptions{})
			c.Assert(err, qt.IsNil)
			other := openRepeatableConnection(c, dbPath)
			mig, err := migrator.NewFSMigrator(openRepeatableConnection(c, dbPath),
				repeatableFiles(map[string]string{"R__user_names.sql": test.body}),
				migrator.WithRepeatableMigrations(),
				migrator.WithStatementObserver(migrator.StatementObserverFunc(
					func(ctx context.Context, _ migrator.StatementEvent) error {
						_, err := other.ExecContext(ctx, "UPDATE schema_migrations_repeatable SET run_id = 'another-run'")
						return err
					},
				)))
			c.Assert(err, qt.IsNil)

			err = mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{})

			c.Assert(err, qt.ErrorIs, migrator.ErrRepeatableClaimLost)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(repeatableRunID(c, dbPath, "user_names"), qt.Equals, "another-run")
			record := repeatableStatus(c, dbPath, repeatableFiles(map[string]string{"R__user_names.sql": test.body})).Repeatables[0]
			c.Assert(record.State, qt.Equals, migrator.RepeatableStateRunning)
			c.Assert(record.AppliedChecksum, qt.Equals, "")
		})
	}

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
