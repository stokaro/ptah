//go:build integration

package migrator_test

import (
	"regexp"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlident"
	"ptah.run/migration/migrator"
)

// repairRecordTables is the table each revision format records a run in.
var repairRecordTables = map[migrator.RevisionTableFormat]string{
	migrator.RevisionTableFormatPtah:  "schema_migrations",
	migrator.RevisionTableFormatAtlas: "atlas_schema_revisions",
}

// repairRecordMigrations is one migration that runs three statements outside a
// transaction. The second fails until the table gate exists.
var repairRecordMigrations = fstest.MapFS{
	"0000000001_ledger.up.sql": {Data: []byte("-- +ptah no_transaction\nINSERT INTO ledger VALUES (10);\n" +
		"INSERT INTO gate VALUES (1);\nINSERT INTO ledger VALUES (20);\n")},
	"0000000001_ledger.down.sql": {Data: []byte("DELETE FROM ledger WHERE amount > 0;\n")},
}

// recordedRow is what the revision table says of one migration.
type recordedRow struct {
	Dirty          bool
	Applied, Total int
}

// recordedRows reads the revision table of format.
func (r *repeatableEngineTarget) recordedRows(c *qt.C, format migrator.RevisionTableFormat) []recordedRow {
	c.Helper()
	revisions, err := r.migrator(c, repairRecordMigrations).WithRevisionTableFormat(format).GetRevisions(c.Context())
	c.Assert(err, qt.IsNil)
	rows := make([]recordedRow, 0, len(revisions))
	for _, revision := range revisions {
		rows = append(rows, recordedRow{Dirty: revision.Dirty, Applied: revision.Applied, Total: revision.Total})
	}
	return rows
}

// ledgerTotal sums what the statements of the body inserted.
func (r *repeatableEngineTarget) ledgerTotal(c *qt.C) int64 {
	c.Helper()
	return scalarInt(c, r.conn, "SELECT COALESCE(SUM(amount), 0) FROM ledger")
}

// The last step of a repair rewrites the row of the migration, which is the
// only record of the statements that ran. The rewrite updates the row in
// place, so a server that refuses an insert does not lose it.
func TestRepairMigrationRewritesTheRowInPlaceLive(t *testing.T) {
	tests := []struct {
		engine repeatableEngine
		// refuseInserts creates a trigger that refuses an insert into {table}.
		refuseInserts string
	}{
		{
			engine:        repeatableSQLServer,
			refuseInserts: "CREATE TRIGGER refuse_insert ON {table} AFTER INSERT AS THROW 51000, 'disk full', 1;",
		},
		{
			engine: repeatableOracle,
			refuseInserts: "CREATE TRIGGER refuse_insert BEFORE INSERT ON {table} BEGIN " +
				"RAISE_APPLICATION_ERROR(-20001, 'disk full'); END;",
		},
	}
	for _, test := range tests {
		for format, table := range repairRecordTables {
			t.Run(test.engine.name+"/"+string(format), func(t *testing.T) {
				c := qt.New(t)
				r := newRepeatableEngineTarget(c, t, test.engine)
				r.exec(c, "CREATE TABLE ledger (amount INTEGER PRIMARY KEY)")
				mig := r.migrator(c, repairRecordMigrations).WithRevisionTableFormat(format)
				c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)
				c.Assert(r.recordedRows(c, format), qt.DeepEquals, []recordedRow{{Dirty: true, Applied: 1, Total: 3}})
				r.exec(c, "CREATE TABLE gate (id INTEGER PRIMARY KEY)",
					strings.ReplaceAll(test.refuseInserts, "{table}", sqlident.Qualified(test.engine.dialect, "", table)))

				err := mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, ResumeFrom: 2})

				c.Assert(err, qt.IsNil)
				c.Assert(r.recordedRows(c, format), qt.DeepEquals, []recordedRow{{Applied: 3, Total: 3}})
				c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
				c.Assert(r.ledgerTotal(c), qt.Equals, int64(30))
			})
		}
	}
}

// A row whose partial_hashes nothing reads, such as the hexadecimal digits of
// the list, stops every command that reads the history. The error names a way
// out: with the JSON null in its place the unchanged file resumes after the
// statements that ran.
func TestUnreadablePartialHashesNameAWayOutLive(t *testing.T) {
	c := qt.New(t)
	r := newRepeatableEngineTarget(c, t, repeatableOracle)
	r.exec(c, "CREATE TABLE ledger (amount INTEGER PRIMARY KEY)")
	mig := r.migrator(c, repairRecordMigrations).WithRevisionTableFormat(migrator.RevisionTableFormatAtlas)
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)
	table := mig.MigrationsTableIdentifier()
	r.exec(c, "UPDATE "+table+" SET partial_hashes = '5B2268313A2B22'", "CREATE TABLE gate (id INTEGER PRIMARY KEY)")
	retry := migrator.MigrateUpOptions{AllowDirty: true}

	c.Assert(mig.MigrateUpWithOptions(c.Context(), retry), qt.ErrorMatches,
		`(?s).*invalid Atlas partial_hashes: .*; set partial_hashes of this version in `+regexp.QuoteMeta(table)+` to the text 'null', .*`)
	r.exec(c, "UPDATE "+table+" SET partial_hashes = 'null'")

	c.Assert(mig.MigrateUpWithOptions(c.Context(), retry), qt.IsNil)
	c.Assert(r.recordedRows(c, migrator.RevisionTableFormatAtlas), qt.DeepEquals, []recordedRow{{Applied: 3, Total: 3}})
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(30))
}

// The same row over a corrected file: nothing shows that the statements it
// counts are the ones that ran, so up refuses it. The repair it names runs the
// rest of the file.
func TestCorrectedFileWithoutPartialHashesResumesLive(t *testing.T) {
	c := qt.New(t)
	r := newRepeatableEngineTarget(c, t, repeatableOracle)
	r.exec(c, "CREATE TABLE ledger (amount INTEGER PRIMARY KEY)")
	failed := r.migrator(c, repairRecordMigrations).WithRevisionTableFormat(migrator.RevisionTableFormatAtlas)
	c.Assert(failed.MigrateUp(c.Context()), qt.IsNotNil)
	r.exec(c, "UPDATE "+failed.MigrationsTableIdentifier()+" SET partial_hashes = 'null'")
	mig := r.migrator(c, fstest.MapFS{
		"0000000001_ledger.up.sql": {Data: []byte("-- +ptah no_transaction\nINSERT INTO ledger VALUES (10);\n" +
			"INSERT INTO ledger VALUES (3);\nINSERT INTO ledger VALUES (20);\n")},
		"0000000001_ledger.down.sql": repairRecordMigrations["0000000001_ledger.down.sql"],
	}).WithRevisionTableFormat(migrator.RevisionTableFormatAtlas)

	refused := mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})
	err := mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, ResumeFrom: 2, Force: true})

	c.Assert(refused, qt.ErrorMatches, `(?s).*the row counts 1 of 3 statements as committed: compare them with what ran .*`+
		`--resume-from 2 --force.*`)
	c.Assert(err, qt.IsNil)
	c.Assert(r.recordedRows(c, migrator.RevisionTableFormatAtlas), qt.DeepEquals, []recordedRow{{Applied: 3, Total: 3}})
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(33))
}

// A forced repair may resume a migration the revision table has no row for.
// It writes the row before its first statement, with the statements the
// operator says ran, so a resume that stops leaves what a run leaves.
func TestRepairMigrationResumesWithoutARowLive(t *testing.T) {
	engines := []repeatableEngine{
		repeatablePostgres, repeatableMySQL, repeatableMariaDB, repeatableSQLServer, repeatableOracle, repeatableClickHouse,
	}
	for _, engine := range engines {
		for format := range repairRecordTables {
			t.Run(engine.name+"/"+string(format), func(t *testing.T) {
				c := qt.New(t)
				r := newRepeatableEngineTarget(c, t, engine)
				r.exec(c, "CREATE TABLE ledger (amount INTEGER PRIMARY KEY)")
				mig := r.migrator(c, repairRecordMigrations).WithRevisionTableFormat(format)

				err := mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, Force: true, ResumeFrom: 2})

				c.Assert(err, qt.ErrorMatches, `(?s)failed to resume migration 1: .*`)
				c.Assert(r.recordedRows(c, format), qt.DeepEquals, []recordedRow{{Dirty: true, Applied: 1, Total: 3}})

				r.exec(c, "CREATE TABLE gate (id INTEGER PRIMARY KEY)")
				c.Assert(mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, ResumeFrom: 2}), qt.IsNil)
				c.Assert(r.recordedRows(c, format), qt.DeepEquals, []recordedRow{{Applied: 3, Total: 3}})
				c.Assert(r.ledgerTotal(c), qt.Equals, int64(20))
			})
		}
	}
}
