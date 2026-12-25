//go:build integration

package migrator_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/migrator"
)

// A server can commit a statement and answer it with an error that does not say
// so. Each row commits rows in the second statement of a migration and then
// gives such an answer, which the row keeps as an unknown outcome: a retry or
// a resume would write the rows again.
//
// The procedures and the block stand in for a server that loses the outcome: they
// commit and raise the code themselves. ClickHouse needs no stand-in, because an INSERT
// that runs out of time keeps the blocks it wrote.
func TestMigrateUpKeepsTheOutcomeAServerLeavesOpenLive(t *testing.T) {
	const ledger = "CREATE TABLE ledger (amount INTEGER)"
	postgresProcedure := `CREATE PROCEDURE ambiguous() LANGUAGE plpgsql AS $$
BEGIN
	INSERT INTO ledger VALUES (10);
	COMMIT;
	RAISE EXCEPTION 'result is ambiguous' USING ERRCODE = '40003';
END $$`
	mysqlProcedure := `CREATE PROCEDURE ambiguous()
BEGIN
	INSERT INTO ledger VALUES (10);
	COMMIT;
	SIGNAL SQLSTATE 'HY000' SET MYSQL_ERRNO = 2013, MESSAGE_TEXT = 'Lost connection to MySQL server during query';
END`
	tests := []struct {
		engine    repeatableEngine
		setup     []string
		statement string
		wantError string
	}{
		{
			engine: repeatablePostgres, setup: []string{ledger, postgresProcedure},
			statement: "CALL ambiguous();", wantError: `.*: ERROR: result is ambiguous \(SQLSTATE 40003\)`,
		},
		{
			engine: repeatableMySQL, setup: []string{ledger, mysqlProcedure},
			statement: "CALL ambiguous();", wantError: `.*: Error 2013 \(HY000\): Lost connection to MySQL server during query`,
		},
		{
			engine: repeatableMariaDB, setup: []string{ledger, mysqlProcedure},
			statement: "CALL ambiguous();", wantError: `.*: Error 2013 \(HY000\): Lost connection to MySQL server during query`,
		},
		{
			engine: repeatableSQLServer,
			setup: []string{ledger, `CREATE PROCEDURE ambiguous AS
BEGIN
	INSERT INTO ledger VALUES (10);
	RAISERROR('the session ends here', 20, 1) WITH LOG;
END`},
			statement: "EXEC ambiguous;", wantError: `.*: SQL Server had internal error`,
		},
		{
			engine: repeatableOracle,
			setup:  []string{ledger},
			statement: `DECLARE
	session_killed EXCEPTION;
	PRAGMA EXCEPTION_INIT(session_killed, -28);
BEGIN
	INSERT INTO ledger VALUES (10);
	EXECUTE IMMEDIATE 'CREATE TABLE committed (id INTEGER)';
	RAISE session_killed;
END;
/`,
			wantError: `(?s).*: ORA-00028: .*`,
		},
		{
			engine: repeatableClickHouse,
			setup:  []string{"CREATE TABLE ledger (amount Int32) ENGINE = MergeTree ORDER BY tuple()"},
			statement: "INSERT INTO ledger SELECT 10 FROM numbers(1000) WHERE sleepEachRow(0.01) = 0 " +
				"SETTINGS max_execution_time = 1, max_block_size = 10, min_insert_block_size_rows = 1, max_threads = 1;",
			wantError: `(?s).*: code: 159, .*`,
		},
	}
	for _, test := range tests {
		for _, format := range []migrator.RevisionTableFormat{migrator.RevisionTableFormatPtah, migrator.RevisionTableFormatAtlas} {
			t.Run(test.engine.name+"/"+string(format), func(t *testing.T) {
				c := qt.New(t)
				r := newRepeatableEngineTarget(c, t, test.engine)
				r.exec(c, test.setup...)
				mig := r.migrator(c, fstest.MapFS{
					"0000000001_rows.up.sql": {Data: []byte(
						"-- +ptah no_transaction\nINSERT INTO ledger VALUES (1);\n" + test.statement + "\n")},
					"0000000001_rows.down.sql": {Data: []byte("DELETE FROM ledger WHERE amount > 0;\n")},
				}).WithRevisionTableFormat(format)

				failure := mig.MigrateUp(c.Context())

				c.Assert(failure, qt.IsNotNil)
				// The second statement wrote more than the row of the first one.
				total := r.ledgerTotal(c)
				c.Assert(total > 1, qt.IsTrue, qt.Commentf("the run: %v", failure))
				revisions, err := mig.GetRevisions(c.Context())
				c.Assert(err, qt.IsNil)
				c.Assert(revisions, qt.HasLen, 1)
				c.Assert(revisions[0].StatementOutcomeUnknown(), qt.IsTrue)
				c.Assert(revisions[0].Applied, qt.Equals, 1)
				c.Assert(revisions[0].Error, qt.Matches, test.wantError)
				c.Assert(mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true}), qt.ErrorMatches,
					`(?s).*cannot resume automatically: the outcome of statement 2 is unknown; .*`)
				c.Assert(mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, ResumeFrom: 2}), qt.ErrorMatches,
					`(?s)migration 1 has an unknown outcome for statement 2 of 2, .*--force --resume-from 2 if it kept nothing.*`)
				c.Assert(r.ledgerTotal(c), qt.Equals, total)
			})
		}
	}
}
