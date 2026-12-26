package migrator_test

import (
	"context"
	"errors"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/migration/migrator"
)

// threeInserts is a migration whose statements each commit on their own. The
// third fails until the table gate exists.
var threeInserts = fstest.MapFS{
	"0000000001_rows.up.sql": {Data: []byte("-- +ptah no_transaction\nINSERT INTO ledger VALUES (1);\n" +
		"INSERT INTO ledger VALUES (2);\nINSERT INTO gate VALUES (3);\n")},
	"0000000001_rows.down.sql": {Data: []byte("-- +ptah no_transaction\nDELETE FROM ledger WHERE id = 2;\n" +
		"DELETE FROM ledger WHERE id = 1;\nDELETE FROM gate;\n")},
}

// recordWrites is a database that writes down every change of the count of
// applied statements in the revision table, as "<applied> <statement marked>".
func recordWrites(c *qt.C) (*migrator.Migrator, *dbschema.DatabaseConnection) {
	conn := sqliteConnection(c, "ledger.db")
	mig, err := migrator.NewFSMigrator(conn, threeInserts)
	c.Assert(err, qt.IsNil)
	c.Assert(mig.Initialize(c.Context()), qt.IsNil)
	for _, statement := range []string{
		"CREATE TABLE ledger (id INTEGER)",
		"CREATE TABLE writes (id INTEGER PRIMARY KEY, what TEXT)",
		"CREATE TRIGGER watch AFTER UPDATE ON schema_migrations BEGIN INSERT INTO writes (what) VALUES " +
			"(NEW.applied || ' ' || COALESCE(NEW.error_stmt, '')); END",
	} {
		c.Assert(conn.SchemaWriter().ExecuteSQL(c.Context(), statement), qt.IsNil)
	}
	return mig, conn
}

func writtenRecords(c *qt.C, conn *dbschema.DatabaseConnection) []string {
	rows, err := conn.QueryContext(c.Context(), "SELECT what FROM writes ORDER BY id")
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var written []string
	for rows.Next() {
		var what string
		c.Assert(rows.Scan(&what), qt.IsNil)
		written = append(written, what)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return written
}

// The mark before a statement counts the one before it, so a statement costs
// one write, and the last one a checkpoint and the record of the whole run.
func TestStatementProgressIsWrittenOncePerStatement_HappyPath(t *testing.T) {
	c := qt.New(t)
	mig, conn := recordWrites(c)
	c.Assert(conn.SchemaWriter().ExecuteSQL(c.Context(), "CREATE TABLE gate (id INTEGER)"), qt.IsNil)

	c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)

	c.Assert(writtenRecords(c, conn), qt.DeepEquals, []string{
		"0 INSERT INTO ledger VALUES (1)", "1 INSERT INTO ledger VALUES (2)", "2 INSERT INTO gate VALUES (3)", "3 ", "3 ",
	})
}

// A resume counts the statements that ran before it, and writes as a run does.
func TestStatementProgressIsWrittenOncePerStatement_Resume(t *testing.T) {
	c := qt.New(t)
	mig, conn := recordWrites(c)
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)
	c.Assert(conn.SchemaWriter().ExecuteSQL(c.Context(), "CREATE TABLE gate (id INTEGER)"), qt.IsNil)
	c.Assert(conn.SchemaWriter().ExecuteSQL(c.Context(), "DELETE FROM writes"), qt.IsNil)

	err := mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, ResumeFrom: 2})

	c.Assert(err, qt.IsNil)
	c.Assert(writtenRecords(c, conn), qt.DeepEquals, []string{
		"1 INSERT INTO ledger VALUES (2)", "2 INSERT INTO gate VALUES (3)", "3 ", "3 ",
	})
}

// An observer is called after the record counts the statement, so a run that it
// stops leaves that statement applied.
func TestStatementProgressIsWrittenBeforeTheObserver(t *testing.T) {
	c := qt.New(t)
	conn := sqliteConnection(c, "ledger.db")
	recorded := -1
	mig, err := migrator.NewFSMigrator(conn, threeInserts, migrator.WithStatementObserver(
		migrator.StatementObserverFunc(func(ctx context.Context, _ migrator.StatementEvent) error {
			err := conn.QueryRowContext(ctx, "SELECT applied FROM schema_migrations WHERE COALESCE(error, '') = ''").Scan(&recorded)
			return errors.Join(err, errors.New("the observer stops here"))
		})))
	c.Assert(err, qt.IsNil)
	c.Assert(conn.SchemaWriter().ExecuteSQL(c.Context(), "CREATE TABLE ledger (id INTEGER)"), qt.IsNil)

	c.Assert(mig.MigrateUp(c.Context()), qt.ErrorMatches, "(?s).*the observer stops here.*")

	c.Assert(recorded, qt.Equals, 1)
	revisions, err := mig.GetRevisions(c.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(revisions, qt.HasLen, 1)
	c.Assert(revisions[0].Applied, qt.Equals, 1)
	c.Assert(revisions[0].StatementOutcomeUnknown(), qt.IsFalse)
}
