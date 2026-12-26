//go:build integration

package migrator_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/migrator"
)

// longInsert writes one row with a statement of 300 KB, which holds more
// quotes than anything else, so a driver that writes a value into its
// statement doubles it. length is the engine's function for the length of a
// text. No literal is longer than Oracle reads.
func longInsert(length string) string {
	term := length + "('" + strings.Repeat("''", 1900) + "')"
	return "INSERT INTO ledger VALUES (" + strings.Repeat(term+" + ", 79) + term + ");\n"
}

// A server runs statements that its columns, or the statement that records
// them, cannot carry: a MySQL TEXT column holds 64 KB, and ClickHouse reads the
// rows of an INSERT outside max_query_size. The record holds the start of such
// a statement, before it runs and after it fails.
func TestMigrateUpRecordsALongStatementLive(t *testing.T) {
	engines := []struct {
		engine repeatableEngine
		ledger string
		insert string
		total  int64
	}{
		{engine: repeatablePostgres, ledger: "CREATE TABLE ledger (amount INTEGER)", insert: longInsert("LENGTH"), total: 152000},
		{engine: repeatableCockroachDB, ledger: "CREATE TABLE ledger (amount INTEGER)", insert: longInsert("LENGTH"), total: 152000},
		{engine: repeatableMySQL, ledger: "CREATE TABLE ledger (amount INTEGER)", insert: longInsert("LENGTH"), total: 152000},
		{engine: repeatableMariaDB, ledger: "CREATE TABLE ledger (amount INTEGER)", insert: longInsert("LENGTH"), total: 152000},
		{engine: repeatableSQLServer, ledger: "CREATE TABLE ledger (amount INTEGER)", insert: longInsert("LEN"), total: 152000},
		{engine: repeatableOracle, ledger: "CREATE TABLE ledger (amount INTEGER)", insert: longInsert("LENGTH"), total: 152000},
		{
			engine: repeatableClickHouse, ledger: "CREATE TABLE ledger (amount Int32) ENGINE = MergeTree ORDER BY tuple()",
			insert: "INSERT INTO ledger SETTINGS async_insert = 0 VALUES " + strings.Repeat("(1), ", 79999) + "(1);\n", total: 80000,
		},
	}
	formats := []migrator.RevisionTableFormat{migrator.RevisionTableFormatPtah, migrator.RevisionTableFormatAtlas}
	for _, test := range engines {
		for _, format := range formats {
			t.Run(test.engine.name+"/"+string(format), func(t *testing.T) {
				c := qt.New(t)
				r := newRepeatableEngineTarget(c, t, test.engine)
				mig := r.migrator(c, oneStatementMigration("", test.insert)).
					WithRevisionTableFormat(format).WithTransactionMode(migrator.MigrationTxModeNone)
				c.Assert(mig.MigrateUp(c.Context()), qt.ErrorMatches, `(?s)failed to apply migration 1: failed to execute .*`)
				revisions, err := mig.GetRevisions(c.Context())
				c.Assert(err, qt.IsNil)
				c.Assert(revisions, qt.HasLen, 1)
				c.Assert(revisions[0].StatementOutcomeUnknown(), qt.IsFalse)
				c.Assert(revisions[0].Error, qt.Not(qt.Equals), "")
				c.Assert(revisions[0].ErrorStatement, qt.Matches, `(?s)INSERT INTO ledger .*\.\.\. \(\d+ more bytes\)`)
				r.exec(c, test.ledger)

				err = mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

				c.Assert(err, qt.IsNil)
				c.Assert(r.ledgerTotal(c), qt.Equals, test.total)
			})
		}
	}
}
