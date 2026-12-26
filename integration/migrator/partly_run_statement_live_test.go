//go:build integration

package migrator_test

import (
	"slices"
	"strconv"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
	"ptah.run/migration/migrator"
)

// One statement can leave part of its work behind when it fails: a ClickHouse
// INSERT keeps the blocks before the one that failed, and a procedure or a
// PL/SQL block keeps what it committed. A second run would repeat that part.

// clickHouseLedger creates the table the inserts of a test write into.
const clickHouseLedger = "CREATE TABLE ledger (amount Int32, CONSTRAINT small CHECK amount < 10) ENGINE = MergeTree ORDER BY tuple()"

// clickHouseDictionary creates a dictionary over table, which has the columns
// id and total and no amount, or does not exist. The dictionary reads its source
// when the first row asks it for a key, and the server analyzes the query of the
// source then.
func clickHouseDictionary(table string) []string {
	return []string{
		"ALTER TABLE ledger DROP CONSTRAINT small",
		"CREATE TABLE source (id UInt64, total Int32) ENGINE = MergeTree ORDER BY id",
		"CREATE DICTIONARY names (id UInt64, amount Int32) PRIMARY KEY id " +
			"SOURCE(CLICKHOUSE(USER 'ptah_user' PASSWORD 'ptah_password' TABLE '" + table + "')) LAYOUT(FLAT()) LIFETIME(0)",
	}
}

const (
	clickHouseSmallBlocks = " SETTINGS max_block_size = 1000, min_insert_block_size_rows = 1000, min_insert_block_size_bytes = 1, max_threads = 1"
	// clickHouseLateLookup asks the dictionary in its last ten rows.
	clickHouseLateLookup = "INSERT INTO ledger SELECT if(number < 10000, 1, dictGet(currentDatabase() || '.names', 'amount', number)) " +
		"FROM numbers(10010)" + clickHouseSmallBlocks
)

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
		{
			name:    "a dictionary of a missing table",
			before:  clickHouseDictionary("missing"),
			insert:  clickHouseLateLookup,
			written: 9000,
			answer:  "UNKNOWN_TABLE|Unknown table",
		},
		{
			name:    "a dictionary of a missing column",
			before:  clickHouseDictionary("source"),
			insert:  clickHouseLateLookup,
			written: 9000,
			answer:  "UNKNOWN_IDENTIFIER|Unknown expression|Missing columns",
		},
		{
			name: "a constraint that asks a dictionary of a missing table",
			before: slices.Concat(clickHouseDictionary("missing"), []string{
				"ALTER TABLE ledger ADD CONSTRAINT known CHECK if(amount < 10000, 1, dictHas(currentDatabase() || '.names', toUInt64(amount)))",
			}),
			insert:  "INSERT INTO ledger SELECT number FROM numbers(10010)" + clickHouseSmallBlocks,
			written: 9000,
			answer:  "UNKNOWN_TABLE|Unknown table",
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

// A row that another tool or another version of Ptah wrote holds the server's
// error alone. It does not say that some rows of the INSERT stayed, so the
// retry does not run the statement again.
func TestMigrateUpAsksAboutAnInsertWithoutANoteLive(t *testing.T) {
	tests := []struct{ name, recorded string }{
		{name: "a broken constraint", recorded: "code: 469, message: Constraint small for table ledger is violated"},
		{name: "a stopped query", recorded: "code: 394, message: Query was cancelled"},
	}
	for _, test := range tests {
		for _, format := range []migrator.RevisionTableFormat{migrator.RevisionTableFormatPtah, migrator.RevisionTableFormatAtlas} {
			t.Run(test.name+"/"+string(format), func(t *testing.T) {
				c := qt.New(t)
				r := newRepeatableEngineTarget(c, t, repeatableClickHouse)
				r.exec(c, clickHouseLedger)
				mig := r.migrator(c, fstest.MapFS{
					"0000000001_rows.up.sql": {Data: []byte("INSERT INTO ledger VALUES (1);\nINSERT INTO ledger SELECT toInt32(number) " +
						"FROM numbers(12) SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1, " +
						"max_threads = 1;\n")},
					"0000000001_rows.down.sql": {Data: []byte("TRUNCATE TABLE ledger;\n")},
				}).WithRevisionTableFormat(format)
				c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)
				written := r.count(c, "SELECT toInt64(count()) FROM ledger")
				c.Assert(written, qt.Not(qt.Equals), 1)
				r.exec(c, "ALTER TABLE "+mig.MigrationsTableIdentifier()+" UPDATE error = '"+test.recorded+
					"' WHERE error != '' SETTINGS mutations_sync = 1", "ALTER TABLE ledger DROP CONSTRAINT small")

				refused := mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

				c.Assert(refused, qt.ErrorMatches, `(?s).*cannot resume automatically: .* the revision does not say what the database `+
					`kept[,;] .* if it kept nothing of statement 2 and of the ones after it, use .*--resume-from 2.*`)
				c.Assert(r.count(c, "SELECT toInt64(count()) FROM ledger"), qt.Equals, written)
			})
		}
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
		{name: "a value of another type after a format", insert: `INSERT INTO ledger FORMAT JSONEachRow {"amount": "x"}`},
		{name: "a constant of another type", insert: "INSERT INTO ledger SELECT 'x'"},
		{name: "a constant with no conversion", insert: "INSERT INTO ledger SELECT [1]"},
		{name: "an unknown element of an enum", insert: "INSERT INTO kinds SELECT 'nosuch'"},
		{name: "arguments of another type", insert: "INSERT INTO ledger SELECT plus('a', 1)"},
		{name: "an aggregate in an aggregate", insert: "INSERT INTO ledger SELECT sum(sum(number)) FROM numbers(3)"},
		{name: "a missing type", insert: "INSERT INTO ledger SELECT CAST(1 AS NoType)"},
		{name: "a wrong argument", insert: "INSERT INTO ledger SELECT dateDiff('nounit', now(), now())"},
		{name: "a subquery of several rows", insert: "INSERT INTO ledger SELECT (SELECT number FROM numbers(3))"},
		{name: "a condition of another type", insert: "INSERT INTO ledger SELECT 1 WHERE 'a'"},
		{name: "a UNION ALL of other columns", insert: "INSERT INTO ledger SELECT 1 UNION ALL SELECT 1, 2"},
		{name: "an alias that is used twice", insert: "INSERT INTO ledger SELECT a FROM (SELECT number AS a, number + 1 AS a FROM numbers(3))"},
		{name: "FINAL on a table without it", insert: "INSERT INTO ledger SELECT toInt32(kind) FROM remembered FINAL"},
		{name: "SAMPLE on a table without it", insert: "INSERT INTO ledger SELECT amount FROM ledger SAMPLE 0.5"},
		{name: "an ASOF JOIN without its condition", insert: "INSERT INTO ledger SELECT a.amount FROM ledger AS a ASOF JOIN ledger AS b ON a.amount = b.amount"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, repeatableClickHouse)
			r.exec(c, clickHouseLedger)
			r.exec(c, "CREATE TABLE kinds (kind Enum8('a' = 1)) ENGINE = MergeTree ORDER BY tuple()")
			r.exec(c, "CREATE TABLE remembered (kind Int32) ENGINE = Memory")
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

// ClickHouse statements other than an INSERT keep a part of their work too, on
// both ends of the supported release lines.
func TestMigrateUpKeepsAPartlyRunClickHouseStatementUnknownLive(t *testing.T) {
	old := repeatableClickHouse
	old.name, old.admin = "clickhouse 24.10", dbtarget.ClickHouse2410
	inRows := " SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1, max_threads = 1"
	partitions := []string{
		"CREATE TABLE source (part Int32, amount Int32) ENGINE = MergeTree PARTITION BY part ORDER BY tuple()",
		"INSERT INTO source SELECT number, 1 FROM numbers(3)",
		"CREATE TABLE ledger AS source",
	}
	tests := []struct {
		name      string
		engine    repeatableEngine
		before    []string
		statement string
		// amount is what the ledger holds after the failure.
		amount string
	}{
		{
			name: "two partitions, the second of a missing table", engine: repeatableClickHouse, before: partitions,
			statement: "ALTER TABLE ledger ATTACH PARTITION 1 FROM source, ATTACH PARTITION 2 FROM missing", amount: "1",
		},
		{
			name: "two partitions, the second of a missing table", engine: old, before: partitions,
			statement: "ALTER TABLE ledger ATTACH PARTITION 1 FROM source, ATTACH PARTITION 2 FROM missing", amount: "1",
		},
		{
			name: "an INSERT as another user", engine: repeatableClickHouse, before: []string{clickHouseLedger},
			statement: "EXECUTE AS ptah_user INSERT INTO ledger SELECT 1 + throwIf(number = 3) FROM numbers(5)" + inRows,
			amount:    "1|2|3",
		},
		{
			name: "a table that is filled", engine: old,
			statement: "CREATE TABLE IF NOT EXISTS ledger ENGINE = MergeTree ORDER BY tuple() AS " +
				"SELECT 1 + throwIf(number = 3) AS amount FROM numbers(5)" + inRows,
			amount: "1|2|3",
		},
		{
			name: "a table that is filled with a column too many", engine: old,
			statement: "CREATE TABLE IF NOT EXISTS ledger (amount Int32) ENGINE = MergeTree ORDER BY tuple() AS SELECT 1, 2",
			amount:    "0",
		},
		{
			name: "a view that is populated", engine: old, before: partitions[:2],
			statement: "CREATE MATERIALIZED VIEW IF NOT EXISTS ledger ENGINE = MergeTree ORDER BY tuple() POPULATE AS " +
				"SELECT amount + throwIf(part = 2) AS amount FROM source" + inRows,
			amount: "0|1|2",
		},
	}
	for _, test := range tests {
		t.Run(test.engine.name+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, test.engine)
			for _, statement := range test.before {
				r.exec(c, statement)
			}
			mig := r.migrator(c, fstest.MapFS{
				"0000000001_rows.up.sql":   {Data: []byte("CREATE TABLE first (id Int32) ENGINE = Memory;\n" + test.statement + ";\n")},
				"0000000001_rows.down.sql": {Data: []byte("DROP TABLE first;\n")},
			})

			c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)

			const total = "SELECT toInt64(sum(amount)) FROM ledger"
			kept := r.count(c, total)
			c.Assert(strconv.Itoa(kept), qt.Matches, test.amount)
			revisions, err := mig.GetRevisions(c.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(revisions, qt.HasLen, 1)
			c.Assert(revisions[0].StatementOutcomeUnknown(), qt.IsTrue)
			c.Assert(mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true}), qt.ErrorMatches,
				`(?s).*cannot resume automatically: the outcome of statement 2 is unknown; .*`)
			c.Assert(r.count(c, total), qt.Equals, kept)
		})
	}
}

// A statement of the same kinds that left nothing runs again after the file is
// corrected.
func TestMigrateUpRetriesARefusedClickHouseStatementLive(t *testing.T) {
	old := repeatableClickHouse
	old.name, old.admin = "clickhouse 24.10", dbtarget.ClickHouse2410
	tests := []struct {
		name      string
		engine    repeatableEngine
		statement string
	}{
		{name: "one partition of a missing table", engine: repeatableClickHouse, statement: "ALTER TABLE ledger ATTACH PARTITION 1 FROM missing"},
		{name: "every partition of a table of another structure", engine: repeatableClickHouse, statement: "ALTER TABLE ledger ATTACH PARTITION ALL FROM other"},
		{name: "an INSERT of a missing column as another user", engine: repeatableClickHouse, statement: "EXECUTE AS ptah_user INSERT INTO ledger SELECT nosuch"},
		{name: "an INSERT from a missing file", engine: old, statement: "INSERT INTO ledger SELECT 1, v FROM file('no_such.csv', 'CSV', 'v Int32')"},
		{name: "a table filled from a missing column", engine: old, statement: "CREATE TABLE IF NOT EXISTS made ENGINE = MergeTree ORDER BY tuple() AS SELECT nosuch FROM ledger"},
		{name: "a table that the server takes away", engine: repeatableClickHouse, statement: "CREATE TABLE IF NOT EXISTS made ENGINE = MergeTree ORDER BY tuple() AS SELECT throwIf(number = 3) AS amount FROM numbers(5)"},
	}
	for _, test := range tests {
		t.Run(test.engine.name+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, test.engine)
			r.exec(c, "CREATE TABLE ledger (part Int32, amount Int32) ENGINE = MergeTree PARTITION BY part ORDER BY tuple()")
			r.exec(c, "CREATE TABLE other (part Int32, name String) ENGINE = MergeTree PARTITION BY part ORDER BY tuple()")
			files := func(second string) fstest.MapFS {
				return fstest.MapFS{
					"0000000001_rows.up.sql":   {Data: []byte("CREATE TABLE first (id Int32) ENGINE = Memory;\n" + second + ";\n")},
					"0000000001_rows.down.sql": {Data: []byte("DROP TABLE first;\n")},
				}
			}
			c.Assert(r.migrator(c, files(test.statement)).MigrateUp(c.Context()), qt.IsNotNil)

			err := r.migrator(c, files("INSERT INTO ledger VALUES (1, 1)")).
				MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

			c.Assert(err, qt.IsNil)
			c.Assert(r.count(c, "SELECT toInt64(count()) FROM ledger"), qt.Equals, 1)
		})
	}
}

// The operator who checked the database can resume after an unknown outcome in
// both directions: at the statement that left nothing, or after the one that
// did its work.
func TestRepairResumesAnUnknownClickHouseOutcomeWithForceLive(t *testing.T) {
	const insert = "INSERT INTO ledger SELECT toInt32(number) FROM numbers(12) " +
		"SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1, max_threads = 1"
	tests := []struct {
		name       string
		resumeFrom int
		want       int
	}{
		{name: "the statement left nothing", resumeFrom: 2, want: 1},
		{name: "the statement did its work", resumeFrom: 3, want: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, repeatableClickHouse)
			r.exec(c, clickHouseLedger)
			files := func(second string) fstest.MapFS {
				return fstest.MapFS{
					"0000000001_rows.up.sql": {Data: []byte("CREATE TABLE first (id Int32) ENGINE = Memory;\n" + second +
						";\nCREATE TABLE last (id Int32) ENGINE = Memory;\n")},
					"0000000001_rows.down.sql": {Data: []byte("DROP TABLE first;\n")},
				}
			}
			c.Assert(r.migrator(c, files(insert)).MigrateUp(c.Context()), qt.IsNotNil)
			r.exec(c, "TRUNCATE TABLE ledger")
			corrected := r.migrator(c, files("INSERT INTO ledger SELECT 1"))
			c.Assert(corrected.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, ResumeFrom: test.resumeFrom}),
				qt.ErrorMatches, `(?s).*unknown outcome for statement 2 of 3, .*--force --resume-from 2 .*--force --resume-from 3 .*`)

			err := corrected.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, ResumeFrom: test.resumeFrom, Force: true})

			c.Assert(err, qt.IsNil)
			c.Assert(r.count(c, "SELECT toInt64(count()) FROM ledger"), qt.Equals, test.want)
			c.Assert(r.count(c, "SELECT toInt64(count()) FROM last"), qt.Equals, 0)
			revisions, err := corrected.GetRevisions(c.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(revisions[0].State, qt.Equals, "applied")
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
