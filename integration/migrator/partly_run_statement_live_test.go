//go:build integration

package migrator_test

import (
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

			c.Assert(retry, qt.ErrorMatches, `(?s).*statement 2 runs several statements outside a transaction, .*`)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))
		})
	}
}
