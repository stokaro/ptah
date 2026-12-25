//go:build integration

package migrator_test

import (
	"strconv"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/migrator"
)

// One statement can leave part of its work behind when it fails: a ClickHouse
// INSERT keeps the blocks before the one that failed, and a procedure or a
// PL/SQL block keeps what it committed. A second run would repeat that part.

// clickHouseLedger creates the table the inserts of a test write into.
const clickHouseLedger = "CREATE TABLE ledger (amount Int32, CONSTRAINT small CHECK amount < 10) ENGINE = MergeTree ORDER BY tuple()"

// An INSERT that wrote some of its rows, or whose view failed after it wrote
// them, has an unknown outcome although the server answered it.
func TestMigrateUpKeepsAPartlyWrittenInsertUnknownLive(t *testing.T) {
	tests := []struct {
		name    string
		before  []string
		insert  string
		written int
		answer  string
	}{
		{
			name: "a constraint broken in a later block",
			insert: "INSERT INTO ledger SELECT toInt32(number) FROM numbers(12) " +
				"SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1, max_threads = 1",
			written: 9,
			answer:  "VIOLATED_CONSTRAINT|Constraint",
		},
		{
			name: "a view that joins a dropped table",
			before: []string{
				"CREATE TABLE names (amount Int32) ENGINE = MergeTree ORDER BY tuple()",
				"CREATE TABLE seen (amount Int32) ENGINE = MergeTree ORDER BY tuple()",
				"CREATE MATERIALIZED VIEW watch TO seen AS SELECT ledger.amount FROM ledger LEFT JOIN names ON ledger.amount = names.amount",
				"DROP TABLE names",
			},
			insert:  "INSERT INTO ledger SELECT 1",
			written: 1,
			answer:  "names",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, repeatableClickHouse)
			r.exec(c, clickHouseLedger)
			for _, statement := range test.before {
				r.exec(c, statement)
			}
			mig := r.migrator(c, fstest.MapFS{
				"0000000001_rows.up.sql":   {Data: []byte("CREATE TABLE first (id Int32) ENGINE = Memory;\n" + test.insert + ";\n")},
				"0000000001_rows.down.sql": {Data: []byte("DROP TABLE first;\n")},
			})

			failure := mig.MigrateUp(c.Context())

			c.Assert(failure, qt.ErrorMatches, `(?s).*(`+test.answer+`).*`)
			written := r.count(c, "SELECT toInt64(count()) FROM ledger")
			c.Assert(written > 0 && written <= test.written, qt.IsTrue, qt.Commentf("%d rows", written))
			revisions, err := mig.GetRevisions(c.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(revisions, qt.HasLen, 1)
			c.Assert(revisions[0].StatementOutcomeUnknown(), qt.IsTrue)
			c.Assert(revisions[0].Applied, qt.Equals, 1)
			c.Assert(revisions[0].Error, qt.Matches, `(?s)the server's error does not say whether the statement took effect: .*(`+test.answer+`).*`)
			c.Assert(mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true}), qt.ErrorMatches,
				`(?s).*cannot resume automatically: the outcome of statement 2 is unknown; .*`)
			c.Assert(r.count(c, "SELECT toInt64(count()) FROM ledger"), qt.Equals, written)
		})
	}
}

// An INSERT that the server refused before it wrote a row is a failed
// statement, and the retry runs it.
func TestMigrateUpRetriesARefusedInsertLive(t *testing.T) {
	tests := []struct {
		name   string
		insert string
	}{
		{name: "a missing table", insert: "INSERT INTO nosuch SELECT 1"},
		{name: "a missing column of the table", insert: "INSERT INTO ledger (nosuch) SELECT 1"},
		{name: "a missing column of the query", insert: "INSERT INTO ledger SELECT nosuch FROM numbers(3)"},
		{name: "a missing function", insert: "INSERT INTO ledger SELECT nosuch(1)"},
		{name: "a syntax error", insert: "INSERT INTO ledger SELECT 1 FROM FROM"},
		{name: "a broken constraint in a list of values", insert: "INSERT INTO ledger VALUES (1), (2), (11)"},
		{name: "a value of another type", insert: "INSERT INTO ledger VALUES (1), (2), ('x')"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, repeatableClickHouse)
			r.exec(c, clickHouseLedger)
			mig := r.migrator(c, fstest.MapFS{
				"0000000001_rows.up.sql":   {Data: []byte("CREATE TABLE first (id Int32) ENGINE = Memory;\n" + test.insert + ";\n")},
				"0000000001_rows.down.sql": {Data: []byte("DROP TABLE first;\n")},
			})

			c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)

			c.Assert(r.count(c, "SELECT toInt64(count()) FROM ledger"), qt.Equals, 0)
			revisions, err := mig.GetRevisions(c.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(revisions, qt.HasLen, 1)
			c.Assert(revisions[0].State, qt.Equals, "failed")
			c.Assert(revisions[0].StatementOutcomeUnknown(), qt.IsFalse)
			c.Assert(revisions[0].Applied, qt.Equals, 1)
			c.Assert(mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true}), qt.ErrorMatches,
				`(?s)failed to apply migration 1: failed to execute migration SQL: .*`)
		})
	}
}

// A procedure or a block that committed part of its work and then failed does
// not run a second time.
func TestMigrateUpDoesNotRepeatWhatAProcedureCommittedLive(t *testing.T) {
	tests := []struct {
		engine repeatableEngine
		// procedure creates what statement calls. It is empty for a block,
		// which holds its own statements.
		procedure []string
		statement string
	}{
		{
			engine: repeatablePostgres,
			procedure: []string{"CREATE PROCEDURE load_rows() LANGUAGE plpgsql AS " +
				"$$ BEGIN INSERT INTO ledger VALUES (10); COMMIT; INSERT INTO missing VALUES (1); END $$"},
			statement: "CALL load_rows();",
		},
		{
			engine: repeatableMySQL,
			procedure: []string{"CREATE PROCEDURE load_rows() " +
				"BEGIN INSERT INTO ledger VALUES (10); INSERT INTO missing VALUES (1); END"},
			statement: "CALL load_rows();",
		},
		{
			engine: repeatableMariaDB,
			procedure: []string{"CREATE PROCEDURE load_rows() " +
				"BEGIN INSERT INTO ledger VALUES (10); INSERT INTO missing VALUES (1); END"},
			statement: "CALL load_rows();",
		},
		{
			engine: repeatableOracle,
			statement: `BEGIN
	INSERT INTO ledger VALUES (10);
	EXECUTE IMMEDIATE 'CREATE TABLE kept (id INTEGER)';
	EXECUTE IMMEDIATE 'INSERT INTO missing VALUES (1)';
END;
/`,
		},
	}
	for _, test := range tests {
		t.Run(test.engine.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, test.engine)
			r.exec(c, "CREATE TABLE ledger (amount INTEGER)")
			for _, statement := range test.procedure {
				r.exec(c, statement)
			}
			mig := r.migrator(c, fstest.MapFS{
				"0000000001_rows.up.sql": {Data: []byte("-- +ptah no_transaction\n" +
					"INSERT INTO ledger VALUES (1);\n" + test.statement + "\n")},
				"0000000001_rows.down.sql": {Data: []byte("DELETE FROM ledger WHERE amount > 0;\n")},
			})
			c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))

			retry := mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

			c.Assert(retry, qt.ErrorMatches, `(?s).*statement 2 can commit part of its work before it fails, .*`+
				`if it kept nothing of statement 2, use 'ptah migrations repair --version 1 --resume-from 2'.*`)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))
		})
	}
}

// partlyCommittingStatements are statements that commit an INSERT and then
// fail until the table missing exists, when no transaction holds them.
var partlyCommittingStatements = []struct {
	engine    repeatableEngine
	procedure []string
	statement string
}{
	{
		engine: repeatablePostgres,
		procedure: []string{"CREATE PROCEDURE load_rows() LANGUAGE plpgsql AS " +
			"$$ BEGIN INSERT INTO ledger VALUES (10); COMMIT; INSERT INTO missing VALUES (1); END $$"},
		statement: "CALL load_rows();\n",
	},
	{
		engine:    repeatableSQLServer,
		statement: "BEGIN\n  INSERT INTO ledger VALUES (10);\n  INSERT INTO missing VALUES (1);\nEND;\n",
	},
}

// oneStatementMigration is a migration that runs statement, outside a
// transaction where directive says so.
func oneStatementMigration(directive, statement string) fstest.MapFS {
	return fstest.MapFS{
		"0000000001_rows.up.sql":   {Data: []byte(directive + statement)},
		"0000000001_rows.down.sql": {Data: []byte("DELETE FROM ledger WHERE amount > 0;\n")},
	}
}

// A transaction that rolled back took back everything the statement did, so
// the statement runs again, also without a transaction, which a procedure that
// commits needs on PostgreSQL.
func TestMigrateUpRunsAStatementItsTransactionTookBackLive(t *testing.T) {
	for _, test := range partlyCommittingStatements {
		t.Run(test.engine.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, test.engine)
			r.exec(c, append([]string{"CREATE TABLE ledger (amount INTEGER)"}, test.procedure...)...)
			c.Assert(r.up(c, oneStatementMigration("", test.statement), migrator.MigrateUpOptions{}), qt.IsNotNil)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(0))
			r.exec(c, "CREATE TABLE missing (id INTEGER)")

			err := r.up(c, oneStatementMigration("-- +ptah no_transaction\n", test.statement),
				migrator.MigrateUpOptions{AllowDirty: true})

			c.Assert(err, qt.IsNil)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(10))
		})
	}
}

// What a statement committed outside a transaction stays, whatever mode the
// next run chooses.
func TestMigrateUpDoesNotRepeatACommittedPartInATransactionLive(t *testing.T) {
	for _, test := range partlyCommittingStatements {
		t.Run(test.engine.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, test.engine)
			r.exec(c, append([]string{"CREATE TABLE ledger (amount INTEGER)"}, test.procedure...)...)
			failed := r.up(c, oneStatementMigration("-- +ptah no_transaction\n", test.statement), migrator.MigrateUpOptions{})
			c.Assert(failed, qt.IsNotNil)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(10))
			r.exec(c, "CREATE TABLE missing (id INTEGER)")

			err := r.up(c, oneStatementMigration("", test.statement), migrator.MigrateUpOptions{AllowDirty: true})

			c.Assert(err, qt.ErrorMatches, `(?s).*statement 1 can commit part of its work before it fails, .*`)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(10))
		})
	}
}

// A file that opens its own transactions and runs under tx-mode none runs a CALL
// outside those transactions on its own: a retry does not repeat it, and the
// refusal names no resume from a statement.
func TestMigrateUpDoesNotRepeatACallOutsideTheFilesTransactionsLive(t *testing.T) {
	tests := []struct {
		name string
		body string
		kept int64
	}{
		{
			name: "after a transaction",
			body: "BEGIN;\nINSERT INTO ledger VALUES (1);\nCOMMIT;\nCALL load_rows();\nINSERT INTO ledger VALUES (100);\n",
			kept: 11,
		},
		{
			name: "before a transaction",
			body: "CALL load_rows();\nBEGIN;\nINSERT INTO ledger VALUES (1);\nCOMMIT;\n",
			kept: 10,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, repeatablePostgres)
			r.exec(c, append([]string{"CREATE TABLE ledger (amount INTEGER)"}, partlyCommittingStatements[0].procedure...)...)
			mig := r.migrator(c, oneStatementMigration("", test.body), migrator.WithOwnTransactions()).
				WithTransactionMode(migrator.MigrationTxModeNone)
			c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)
			c.Assert(r.ledgerTotal(c), qt.Equals, test.kept)
			r.exec(c, "CREATE TABLE missing (id INTEGER)")

			err := mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

			c.Assert(err, qt.ErrorMatches, `(?s).*can commit part of its work before it fails, .*`+
				`'ptah migrations repair --version 1 --force --runner golang-migrate'.*`)
			c.Assert(r.ledgerTotal(c), qt.Equals, test.kept)
		})
	}
}

// A CALL inside a transaction the file opens is taken back with it, so a retry
// runs the transaction again.
func TestMigrateUpRepeatsACallInsideTheFilesTransactionLive(t *testing.T) {
	c := qt.New(t)
	r := newRepeatableEngineTarget(c, t, repeatablePostgres)
	r.exec(c, append([]string{"CREATE TABLE ledger (amount INTEGER)"}, partlyCommittingStatements[0].procedure...)...)
	mig := r.migrator(c, oneStatementMigration("",
		"INSERT INTO ledger VALUES (100);\nBEGIN;\nCALL load_rows();\nINSERT INTO ledger VALUES (1);\nCOMMIT;\n"),
		migrator.WithOwnTransactions()).WithTransactionMode(migrator.MigrationTxModeNone)
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(100))
	r.exec(c, "CREATE OR REPLACE PROCEDURE load_rows() LANGUAGE plpgsql AS $$ BEGIN INSERT INTO ledger VALUES (10); END $$")

	err := mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

	c.Assert(err, qt.IsNil)
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(111))
}
