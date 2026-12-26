//go:build integration

package migrator_test

import (
	"context"
	"testing"
	"testing/fstest"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/migrator"
)

// ClickHouse and Oracle have no transaction that holds a migration file: each
// statement stays from the moment it ran, in the default transaction mode too.
// These tests run a file in that mode, without a directive, and read what an
// attempt that stopped in its second statement leaves for the next command.

// engineLedger creates the table the tests count their rows in.
var engineLedger = map[string]string{
	repeatableClickHouse.name: "CREATE TABLE ledger (amount Int32) ENGINE = MergeTree ORDER BY tuple()",
	repeatableOracle.name:     "CREATE TABLE ledger (amount INTEGER)",
}

// cancelOnceWritten calls run and cancels its context as soon as the ledger
// holds more than the row of the first statement, so the run stops while the
// second statement runs and after it wrote.
func cancelOnceWritten(c *qt.C, r *repeatableEngineTarget, run func(context.Context) error) error {
	c.Helper()
	ctx, cancel := context.WithCancel(c.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	deadline := time.After(time.Minute)
	for r.ledgerTotal(c) <= 1 {
		select {
		case err := <-done:
			c.Fatalf("the run ended before its second statement wrote: %v", err)
		case <-deadline:
			c.Fatal("the second statement wrote nothing in a minute")
		case <-time.After(20 * time.Millisecond):
		}
	}
	cancel()
	return <-done
}

// A statement that was cut off may have written its rows. The row says that its
// outcome is unknown, and neither a retry nor a resume writes them again.
func TestMigrateUpInFileModeKeepsACutOffStatementUnknownLive(t *testing.T) {
	tests := []struct {
		engine    repeatableEngine
		statement string
	}{
		{
			engine: repeatableClickHouse,
			statement: "INSERT INTO ledger SELECT 10 FROM numbers(3000) WHERE sleepEachRow(0.01) = 0 " +
				"SETTINGS max_block_size = 10, min_insert_block_size_rows = 1, max_threads = 1;",
		},
		{
			engine: repeatableOracle,
			statement: `BEGIN
	INSERT INTO ledger VALUES (10);
	EXECUTE IMMEDIATE 'CREATE TABLE committed (id INTEGER)';
	DBMS_SESSION.SLEEP(10);
END;
/`,
		},
	}
	for _, test := range tests {
		for _, format := range []migrator.RevisionTableFormat{migrator.RevisionTableFormatPtah, migrator.RevisionTableFormatAtlas} {
			t.Run(test.engine.name+"/"+string(format), func(t *testing.T) {
				c := qt.New(t)
				r := newRepeatableEngineTarget(c, t, test.engine)
				r.exec(c, engineLedger[test.engine.name])
				mig := r.migrator(c, fstest.MapFS{
					"0000000001_rows.up.sql":   {Data: []byte("INSERT INTO ledger VALUES (1);\n" + test.statement + "\n")},
					"0000000001_rows.down.sql": {Data: []byte("DELETE FROM ledger WHERE amount > 0;\n")},
				}).WithRevisionTableFormat(format)

				failure := cancelOnceWritten(c, r, mig.MigrateUp)

				c.Assert(failure, qt.ErrorIs, context.Canceled)
				revisions, err := mig.GetRevisions(c.Context())
				c.Assert(err, qt.IsNil)
				c.Assert(revisions, qt.HasLen, 1)
				c.Assert(revisions[0].StatementOutcomeUnknown(), qt.IsTrue)
				c.Assert(revisions[0].Applied, qt.Equals, 1)
				c.Assert(mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true}), qt.ErrorMatches,
					`(?s).*cannot resume automatically: the outcome of statement 2 is unknown; .*`)
				c.Assert(mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, ResumeFrom: 2}), qt.ErrorMatches,
					`(?s)migration 1 has an unknown outcome for statement 2 of 2, .*--force --resume-from 2 if it kept nothing.*`)
				c.Assert(r.count(c, "SELECT COUNT(*) FROM ledger WHERE amount = 1"), qt.Equals, 1)
			})
		}
	}
}

// A statement the server refused is recorded as failed, and the retry starts at
// it. The setting that a statement before it made in the first session holds in
// the second one, and the row of the first statement is not written again.
func TestMigrateUpInFileModeResumesAfterARefusedStatementLive(t *testing.T) {
	tests := []struct {
		engine   repeatableEngine
		missing  string
		body     string
		wantLate int
	}{
		{
			engine:  repeatableClickHouse,
			missing: "CREATE TABLE late (amount Int32) ENGINE = MergeTree ORDER BY tuple()",
			body: "INSERT INTO ledger VALUES (1);\nSET max_final_threads = 7;\n" +
				"INSERT INTO late SELECT toInt32(getSetting('max_final_threads'));\n",
			wantLate: 7,
		},
		{
			engine:  repeatableOracle,
			missing: "CREATE TABLE late (amount INTEGER)",
			body: "INSERT INTO ledger VALUES (1);\nALTER SESSION SET NLS_NUMERIC_CHARACTERS = ',.';\n" +
				"INSERT INTO late VALUES (TO_NUMBER('1,5') * 2);\n",
			wantLate: 3,
		},
	}
	for _, test := range tests {
		t.Run(test.engine.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, test.engine)
			r.exec(c, engineLedger[test.engine.name])
			mig := r.migrator(c, fstest.MapFS{
				"0000000001_rows.up.sql":   {Data: []byte(test.body)},
				"0000000001_rows.down.sql": {Data: []byte("DELETE FROM ledger WHERE amount > 0;\n")},
			})
			c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)
			revisions, err := mig.GetRevisions(c.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(revisions, qt.HasLen, 1)
			c.Assert(revisions[0].State, qt.Equals, "failed")
			c.Assert(revisions[0].StatementOutcomeUnknown(), qt.IsFalse)
			c.Assert(revisions[0].Applied, qt.Equals, 2)
			r.exec(c, test.missing)

			c.Assert(mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true}), qt.IsNil)

			c.Assert(r.ledgerTotal(c), qt.Equals, int64(1))
			c.Assert(r.count(c, "SELECT SUM(amount) FROM late"), qt.Equals, test.wantLate)
		})
	}
}
