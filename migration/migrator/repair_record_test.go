package migrator_test

import (
	"context"
	"path/filepath"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/migration/migrator"
)

// The revision row is the only record of the statements of a dirty migration
// that ran. A repair that loses it, or that runs statements with no row to
// record them in, makes the next run execute them again.

// repairRecordUp runs three statements outside a transaction. The second fails
// until the table gate exists.
const repairRecordUp = `-- +ptah no_transaction
INSERT INTO ledger VALUES (10);
INSERT INTO gate VALUES (1);
INSERT INTO ledger VALUES (20);
`

// repairRecordFormats are the layouts a revision table has.
var repairRecordFormats = []migrator.RevisionTableFormat{
	migrator.RevisionTableFormatPtah, migrator.RevisionTableFormatAtlas,
}

// newRepairRecord opens a database that holds the table ledger, and a migrator
// over one migration with the body repairRecordUp.
func newRepairRecord(
	c *qt.C,
	format migrator.RevisionTableFormat,
	options ...migrator.FSProviderOption,
) (*dbschema.DatabaseConnection, *migrator.Migrator) {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+filepath.Join(c.TempDir(), "app.db"))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	execRepairRecord(c, conn, "CREATE TABLE ledger (amount INTEGER)")
	mig, err := migrator.NewFSMigrator(conn, fstest.MapFS{
		"0000000001_ledger.up.sql":   {Data: []byte(repairRecordUp)},
		"0000000001_ledger.down.sql": {Data: []byte("DELETE FROM ledger;\n")},
	}, options...)
	c.Assert(err, qt.IsNil)
	return conn, mig.WithRevisionTableFormat(format)
}

func execRepairRecord(c *qt.C, conn *dbschema.DatabaseConnection, statement string) {
	c.Helper()
	_, err := conn.ExecContext(c.Context(), statement)
	c.Assert(err, qt.IsNil, qt.Commentf("statement: %s", statement))
}

// ledgerTotal sums what the statements of the body inserted.
func ledgerTotal(c *qt.C, conn *dbschema.DatabaseConnection) int {
	c.Helper()
	var total int
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT COALESCE(SUM(amount), 0) FROM ledger").Scan(&total), qt.IsNil)
	return total
}

// repairRecordRow is what the revision table says of the one migration.
type repairRecordRow struct {
	Dirty          bool
	Applied, Total int
}

func repairRecordRows(c *qt.C, mig *migrator.Migrator) []repairRecordRow {
	c.Helper()
	revisions, err := mig.GetRevisions(c.Context())
	c.Assert(err, qt.IsNil)
	rows := make([]repairRecordRow, 0, len(revisions))
	for _, revision := range revisions {
		rows = append(rows, repairRecordRow{Dirty: revision.Dirty, Applied: revision.Applied, Total: revision.Total})
	}
	return rows
}

// revisionTableOf is the name of the table a format records revisions in.
func revisionTableOf(format migrator.RevisionTableFormat) string {
	return map[migrator.RevisionTableFormat]string{
		migrator.RevisionTableFormatPtah:  "schema_migrations",
		migrator.RevisionTableFormatAtlas: "atlas_schema_revisions",
	}[format]
}

func TestRepairMigration_KeepsTheRecord_HappyPath(t *testing.T) {
	for _, format := range repairRecordFormats {
		// The row is rewritten in place. A trigger that refuses an insert
		// stands for whatever can refuse the second half of a write that
		// deletes the row first.
		t.Run(string(format)+": the row of a dirty migration is never deleted", func(t *testing.T) {
			c := qt.New(t)
			conn, mig := newRepairRecord(c, format)
			c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)
			execRepairRecord(c, conn, "CREATE TABLE gate (id INTEGER)")
			execRepairRecord(c, conn, "CREATE TRIGGER refuse BEFORE INSERT ON "+revisionTableOf(format)+
				" BEGIN SELECT RAISE(ABORT, 'disk full'); END")

			err := mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, ResumeFrom: 2})

			c.Assert(err, qt.IsNil)
			c.Assert(repairRecordRows(c, mig), qt.DeepEquals, []repairRecordRow{{Applied: 3, Total: 3}})
			c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
			c.Assert(ledgerTotal(c, conn), qt.Equals, 30)
		})

		t.Run(string(format)+": a forced resume without a row ends in one applied row", func(t *testing.T) {
			c := qt.New(t)
			conn, mig := newRepairRecord(c, format)
			execRepairRecord(c, conn, "CREATE TABLE gate (id INTEGER)")

			err := mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, Force: true, ResumeFrom: 2})

			c.Assert(err, qt.IsNil)
			c.Assert(repairRecordRows(c, mig), qt.DeepEquals, []repairRecordRow{{Applied: 3, Total: 3}})
			c.Assert(ledgerTotal(c, conn), qt.Equals, 20)
		})
	}
}

func TestRepairMigration_KeepsTheRecord_FailurePath(t *testing.T) {
	for _, format := range repairRecordFormats {
		// The Atlas layout has no state column, so a row whose every statement
		// is recorded reads as applied there. Either row stops the next run
		// from executing the body again.
		t.Run(string(format)+": a refused rewrite leaves the row", func(t *testing.T) {
			c := qt.New(t)
			conn, mig := newRepairRecord(c, format)
			c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)
			execRepairRecord(c, conn, "CREATE TABLE gate (id INTEGER)")
			execRepairRecord(c, conn, "CREATE TRIGGER refuse BEFORE UPDATE OF description ON "+revisionTableOf(format)+
				" BEGIN SELECT RAISE(ABORT, 'disk full'); END")

			err := mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, ResumeFrom: 2})

			c.Assert(err, qt.ErrorMatches, `(?s).*disk full.*`)
			c.Assert(repairRecordRows(c, mig), qt.DeepEquals, []repairRecordRow{
				{Dirty: format == migrator.RevisionTableFormatPtah, Applied: 3, Total: 3},
			})
			_ = mig.MigrateUp(c.Context())
			c.Assert(ledgerTotal(c, conn), qt.Equals, 30)
		})

		// A forced resume runs with no row of its own to start from. What it
		// committed before it stopped is recorded as a run records it.
		t.Run(string(format)+": a forced resume without a row leaves the row of a failed run", func(t *testing.T) {
			c := qt.New(t)
			conn, mig := newRepairRecord(c, format)

			err := mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, Force: true, ResumeFrom: 1})

			c.Assert(err, qt.ErrorMatches, `(?s)failed to resume migration 1: .*no such table: gate.*`)
			c.Assert(repairRecordRows(c, mig), qt.DeepEquals, []repairRecordRow{{Dirty: true, Applied: 1, Total: 3}})

			execRepairRecord(c, conn, "CREATE TABLE gate (id INTEGER)")
			c.Assert(mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true}), qt.IsNil)
			c.Assert(ledgerTotal(c, conn), qt.Equals, 30)
			c.Assert(repairRecordRows(c, mig), qt.DeepEquals, []repairRecordRow{{Applied: 3, Total: 3}})
		})

		// The statements the operator says ran are part of the record, with
		// the digest a later resume verifies them by.
		t.Run(string(format)+": a forced resume counts the statements before it", func(t *testing.T) {
			c := qt.New(t)
			conn, mig := newRepairRecord(c, format)

			err := mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, Force: true, ResumeFrom: 2})

			c.Assert(err, qt.ErrorMatches, `(?s)failed to resume migration 1: .*no such table: gate.*`)
			c.Assert(repairRecordRows(c, mig), qt.DeepEquals, []repairRecordRow{{Dirty: true, Applied: 1, Total: 3}})
			execRepairRecord(c, conn, "CREATE TABLE gate (id INTEGER)")
			c.Assert(mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, ResumeFrom: 2}), qt.IsNil)
			c.Assert(ledgerTotal(c, conn), qt.Equals, 20)
		})

		t.Run(string(format)+": a statement does not run when no row can record it", func(t *testing.T) {
			c := qt.New(t)
			var conn *dbschema.DatabaseConnection
			conn, mig := newRepairRecord(c, format, migrator.WithStatementObserver(migrator.StatementObserverFunc(
				func(ctx context.Context, _ migrator.StatementEvent) error {
					_, err := conn.ExecContext(ctx, "DELETE FROM "+revisionTableOf(format))
					return err
				},
			)))
			execRepairRecord(c, conn, "CREATE TABLE gate (id INTEGER)")

			err := mig.MigrateUp(c.Context())

			c.Assert(err, qt.ErrorMatches,
				`(?s).*the revision table holds no row for migration 1, so its progress cannot be recorded.*`)
			c.Assert(ledgerTotal(c, conn), qt.Equals, 10)
		})
	}
}
