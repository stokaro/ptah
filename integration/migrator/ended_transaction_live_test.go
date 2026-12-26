//go:build integration

package migrator_test

import (
	"os"
	"slices"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/generator"
	"ptah.run/migration/migrator"
)

// A SQL Server procedure or trigger can end the transaction of the file that
// runs it. The rollback after the failure then reports no error and takes nothing
// back, so a row that says the database kept nothing would repeat rows that are
// in the table.

// endedTransactions are migrations whose code ends the transaction around them.
// total is what the ledger holds after the failure.
var endedTransactions = []struct {
	name      string
	setup     []string
	statement string
	total     int64
}{
	{
		name:      "a commit and a missing table",
		setup:     []string{"CREATE PROCEDURE outer_rows AS BEGIN INSERT INTO ledger VALUES (10); COMMIT; INSERT INTO missing VALUES (1); END"},
		statement: "EXEC outer_rows;", total: 11,
	},
	{
		name:      "a commit and a throw",
		setup:     []string{"CREATE PROCEDURE outer_rows AS BEGIN INSERT INTO ledger VALUES (10); COMMIT; THROW 50001, 'no', 1; END"},
		statement: "EXEC outer_rows;", total: 11,
	},
	{
		name:      "a commit and a conversion",
		setup:     []string{"CREATE PROCEDURE outer_rows AS BEGIN INSERT INTO ledger VALUES (10); COMMIT; INSERT INTO ledger VALUES ('x'); END"},
		statement: "EXEC outer_rows;", total: 11,
	},
	{
		name: "a commit under XACT_ABORT",
		setup: []string{
			"CREATE PROCEDURE outer_rows AS BEGIN SET XACT_ABORT ON; INSERT INTO ledger VALUES (10); COMMIT; INSERT INTO missing VALUES (1); END",
		},
		statement: "EXEC outer_rows;", total: 11,
	},
	{
		name: "steps that commit",
		setup: []string{
			"CREATE PROCEDURE outer_rows AS BEGIN BEGIN TRY COMMIT; BEGIN TRAN; INSERT INTO ledger VALUES (10); COMMIT; " +
				"BEGIN TRAN; INSERT INTO ledger VALUES (1 / 0); COMMIT; END TRY BEGIN CATCH IF @@TRANCOUNT > 0 ROLLBACK; THROW; END CATCH END",
		},
		statement: "EXEC outer_rows;", total: 11,
	},
	{
		name:      "a commit, another transaction and a later statement",
		setup:     []string{"CREATE PROCEDURE outer_rows AS BEGIN INSERT INTO ledger VALUES (10); COMMIT; BEGIN TRAN; END"},
		statement: "EXEC outer_rows;\nINSERT INTO missing VALUES (1);", total: 11,
	},
	{
		name: "a rollback and a row after it",
		setup: []string{
			"CREATE PROCEDURE outer_rows AS BEGIN BEGIN TRY INSERT INTO ledger VALUES (1 / 0); END TRY " +
				"BEGIN CATCH ROLLBACK; INSERT INTO ledger VALUES (10); THROW; END CATCH END",
		},
		statement: "EXEC outer_rows;", total: 10,
	},
	{
		name:      "a trigger that commits",
		setup:     []string{"CREATE TABLE watched (id INTEGER)", "CREATE TRIGGER watch ON watched AFTER INSERT AS COMMIT"},
		statement: "INSERT INTO watched VALUES (1);", total: 1,
	},
	{
		name: "a trigger that rolls back and writes",
		setup: []string{
			"CREATE TABLE watched (id INTEGER)",
			"CREATE TRIGGER watch ON watched AFTER INSERT AS BEGIN ROLLBACK; INSERT INTO ledger VALUES (10); END",
		},
		statement: "INSERT INTO watched VALUES (1);", total: 10,
	},
	{
		name: "a trigger that rolls back, writes and begins another transaction",
		setup: []string{
			"CREATE TABLE watched (id INTEGER)",
			"CREATE TRIGGER watch ON watched AFTER INSERT AS BEGIN ROLLBACK; INSERT INTO ledger VALUES (10); BEGIN TRAN; END",
		},
		statement: "INSERT INTO watched VALUES (1);\nINSERT INTO missing VALUES (1);", total: 10,
	},
	{
		name:      "a rollback, a row, another transaction and a later conversion",
		setup:     []string{"CREATE PROCEDURE outer_rows AS BEGIN ROLLBACK; INSERT INTO ledger VALUES (10); BEGIN TRAN; END"},
		statement: "EXEC outer_rows;\nINSERT INTO ledger VALUES ('x');", total: 10,
	},
}

func TestMigrateUpRecordsAnEndedFileTransactionLive(t *testing.T) {
	for _, test := range endedTransactions {
		for _, mode := range []migrator.MigrationTxMode{migrator.MigrationTxModeFile, migrator.MigrationTxModeAll} {
			t.Run(test.name+"/"+string(mode), func(t *testing.T) {
				c := qt.New(t)
				r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
				r.exec(c, procedureFixture["sqlserver"]...)
				r.exec(c, test.setup...)
				options := migrator.MigrateUpOptions{AllowDirty: true}
				mig := r.migrator(c, oneStatementMigration("INSERT INTO ledger VALUES (1);\n", test.statement+"\n")).WithTransactionMode(mode)
				c.Assert(mig.MigrateUpWithOptions(c.Context(), options), qt.IsNotNil)
				c.Assert(r.ledgerTotal(c), qt.Equals, test.total)
				revisions, err := mig.GetRevisions(c.Context())
				c.Assert(err, qt.IsNil)
				c.Assert(revisions, qt.HasLen, 1)
				c.Assert(revisions[0].RollbackLeftUnknown(), qt.IsTrue, qt.Commentf("%s", revisions[0].Error))

				err = mig.MigrateUpWithOptions(c.Context(), options)

				c.Assert(err, qt.ErrorMatches, `(?s).*cannot resume automatically: .*inspect the database.*--resume-from 1 --force.*`)
				c.Assert(r.ledgerTotal(c), qt.Equals, test.total)
			})
		}
	}
}

// Where the server alone ended the transaction, or nothing did, the rollback took
// all of the file, and the corrected one runs again.
func TestMigrateUpRetriesARolledBackFileLive(t *testing.T) {
	tests := []struct {
		name      string
		setup     []string
		statement string
		corrected string
	}{
		{name: "a missing table", statement: "INSERT INTO missing VALUES (10);", corrected: "INSERT INTO ledger VALUES (10);"},
		{name: "a value the server cannot convert", statement: "INSERT INTO ledger VALUES ('x');", corrected: "INSERT INTO ledger VALUES (10);"},
		{
			name:      "XACT_ABORT",
			statement: "SET XACT_ABORT ON;\nINSERT INTO missing VALUES (10);", corrected: "SET XACT_ABORT ON;\nINSERT INTO ledger VALUES (10);",
		},
		{
			name: "a value the server cannot convert after a rename", setup: []string{"CREATE TABLE named (id INTEGER)"},
			statement: "EXEC sp_rename 'named', 'renamed';\nINSERT INTO ledger VALUES ('x');",
			corrected: "EXEC sp_rename 'named', 'renamed';\nINSERT INTO ledger VALUES (10);",
		},
		{
			name:      "a procedure that leaves the transaction open",
			setup:     []string{"CREATE PROCEDURE outer_rows AS BEGIN INSERT INTO ledger VALUES (10); THROW 50001, 'no', 1; END"},
			statement: "EXEC outer_rows;", corrected: "EXEC load_rows 10;",
		},
		{
			name:      "a missing table after a procedure",
			statement: "EXEC load_rows 10;\nINSERT INTO missing VALUES (1);", corrected: "EXEC load_rows 10;",
		},
		{
			name:      "a value the server cannot convert after a procedure",
			statement: "EXEC load_rows 10;\nINSERT INTO ledger VALUES ('x');", corrected: "EXEC load_rows 10;",
		},
		{
			name:      "a value the server cannot convert after computed text",
			statement: "EXEC sp_executesql N'DECLARE @s NVARCHAR(50) = N''EXEC load_rows 10''; EXEC (@s);';\nINSERT INTO ledger VALUES ('x');",
			corrected: "EXEC load_rows 10;",
		},
	}
	for _, test := range tests {
		for _, mode := range []migrator.MigrationTxMode{migrator.MigrationTxModeFile, migrator.MigrationTxModeAll} {
			t.Run(test.name+"/"+string(mode), func(t *testing.T) {
				c := qt.New(t)
				r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
				r.exec(c, procedureFixture["sqlserver"]...)
				r.exec(c, test.setup...)
				options := migrator.MigrateUpOptions{AllowDirty: true}
				failed := r.migrator(c, oneStatementMigration("INSERT INTO ledger VALUES (1);\n", test.statement+"\n")).WithTransactionMode(mode)
				c.Assert(failed.MigrateUpWithOptions(c.Context(), options), qt.IsNotNil)
				c.Assert(r.ledgerTotal(c), qt.Equals, int64(0))

				err := r.migrator(c, oneStatementMigration("INSERT INTO ledger VALUES (1);\n", test.corrected+"\n")).
					WithTransactionMode(mode).MigrateUpWithOptions(c.Context(), options)

				c.Assert(err, qt.IsNil)
				c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))
			})
		}
	}
}

// A generated change of a column's type drops the default with an EXEC, converts
// the column and puts the default back with another EXEC. A value the server
// cannot convert ends the transaction between the two, and the file runs again
// once the value is corrected.
func TestMigrateUpRetriesAGeneratedConversionLive(t *testing.T) {
	for _, mode := range []migrator.MigrationTxMode{migrator.MigrationTxModeFile, migrator.MigrationTxModeAll} {
		t.Run(string(mode), func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
			r.exec(c, "CREATE TABLE ledger (amount VARCHAR(20) NOT NULL DEFAULT 'q')", "INSERT INTO ledger VALUES ('x')")
			files, err := generator.GenerateMigration(c.Context(), generator.GenerateMigrationOptions{
				Runtime: must.Must(builtin.New()),
				Generated: &schemamodel.Database{
					Tables: []schemamodel.Table{{StructName: "Ledger", Name: "ledger"}},
					Fields: []schemamodel.Field{{StructName: "Ledger", Name: "amount", Type: "INTEGER", Default: "5"}},
				},
				DBConn: r.conn, MigrationName: "amounts", OutputDir: c.TempDir(),
				DiffPolicy: generator.DiffPolicy{AllowValueRounding: true},
			})
			c.Assert(err, qt.IsNil)
			c.Assert(files.Files, qt.HasLen, 1)
			up, err := os.ReadFile(files.Files[0].UpFile)
			c.Assert(err, qt.IsNil)
			c.Assert(string(up), qt.Matches, `(?s).*EXEC \(@drop\);.*ALTER COLUMN \[amount\] INT.*EXEC sp_executesql.*`)
			options := migrator.MigrateUpOptions{AllowDirty: true}
			mig := r.migrator(c, oneStatementMigration("", string(up))).WithTransactionMode(mode)
			c.Assert(mig.MigrateUpWithOptions(c.Context(), options), qt.ErrorMatches, `(?s).*Conversion failed.*`)
			r.exec(c, "UPDATE ledger SET amount = '7'")

			err = mig.MigrateUpWithOptions(c.Context(), options)

			c.Assert(err, qt.IsNil)
			r.exec(c, "INSERT INTO ledger DEFAULT VALUES")
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(12))
		})
	}
}

// batchOf is a run of two migrations, whose second one the server cannot run.
func batchOf(first, second string) fstest.MapFS {
	return fstest.MapFS{
		"0000000001_first.up.sql":    {Data: []byte(first + "\n")},
		"0000000001_first.down.sql":  {Data: []byte("DELETE FROM ledger;\n")},
		"0000000002_second.up.sql":   {Data: []byte(second + "\n")},
		"0000000002_second.down.sql": {Data: []byte("DELETE FROM ledger;\n")},
	}
}

// One transaction can hold a whole run, and a call in a file that finished counts
// like a call in the file that failed: it matters only where the call can have
// ended the transaction.
func TestMigrateUpRetriesARolledBackBatchLive(t *testing.T) {
	c := qt.New(t)
	r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
	r.exec(c, procedureFixture["sqlserver"]...)
	options := migrator.MigrateUpOptions{AllowDirty: true}
	failed := r.migrator(c, batchOf("EXEC load_rows 1;", "INSERT INTO ledger VALUES ('x');")).WithTransactionMode(migrator.MigrationTxModeAll)
	c.Assert(failed.MigrateUpWithOptions(c.Context(), options), qt.IsNotNil)
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(0))

	err := r.migrator(c, batchOf("EXEC load_rows 1;", "INSERT INTO ledger VALUES (10);")).
		WithTransactionMode(migrator.MigrationTxModeAll).MigrateUpWithOptions(c.Context(), options)

	c.Assert(err, qt.IsNil)
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))
}

func TestMigrateUpRecordsAnEndedBatchTransactionLive(t *testing.T) {
	c := qt.New(t)
	r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
	r.exec(c, procedureFixture["sqlserver"]...)
	r.exec(c, "CREATE PROCEDURE outer_rows AS BEGIN ROLLBACK; INSERT INTO ledger VALUES (10); BEGIN TRAN; END")
	mig := r.migrator(c, batchOf("EXEC outer_rows;", "INSERT INTO ledger VALUES ('x');")).WithTransactionMode(migrator.MigrationTxModeAll)
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)

	err := mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

	c.Assert(err, qt.ErrorMatches, `(?s).*may have left some statements in place.*`)
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(10))
}

// The run asks the server about the transaction after a call, and a query sets
// @@ROWCOUNT. A file that reads the count of the call gets the count of the call.
func TestMigrateUpKeepsTheRowCountOfACallLive(t *testing.T) {
	c := qt.New(t)
	r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
	r.exec(c, procedureFixture["sqlserver"]...)
	r.exec(c, "CREATE PROCEDURE two_rows AS INSERT INTO ledger VALUES (4), (7)")
	mig := r.migrator(c, oneStatementMigration("EXEC two_rows;\nGO\n", "IF @@ROWCOUNT <> 2 THROW 50001, 'another count', 1;\nGO\n"))

	err := mig.MigrateUp(c.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))
}

// A procedure can check the row count of the call before it, and the file does
// not show that read. The right count passes, and a wrong one stops the file.
func TestMigrateUpKeepsTheRowCountForTheNextCallLive(t *testing.T) {
	fixture := append(slices.Clone(procedureFixture["sqlserver"]),
		"CREATE PROCEDURE two_rows AS INSERT INTO ledger VALUES (4), (7)",
		"CREATE PROCEDURE assert_rows @n INTEGER AS IF @@ROWCOUNT <> @n THROW 50001, 'another count', 1",
	)
	calls := func(count string) fstest.MapFS {
		return oneStatementMigration("EXEC two_rows;\nGO\n", "EXEC assert_rows "+count+";\nGO\n")
	}

	t.Run("the count of the call", func(t *testing.T) {
		c := qt.New(t)
		r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
		r.exec(c, fixture...)

		err := r.migrator(c, calls("2")).MigrateUp(c.Context())

		c.Assert(err, qt.IsNil)
		c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))
	})

	t.Run("another count", func(t *testing.T) {
		c := qt.New(t)
		r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
		r.exec(c, fixture...)

		err := r.migrator(c, calls("1")).MigrateUp(c.Context())

		c.Assert(err, qt.ErrorMatches, `(?s).*another count.*`)
		c.Assert(r.ledgerTotal(c), qt.Equals, int64(0))
	})
}

// A setting that stops the session from running statements holds for the files
// after it, so the run stops at the next one and says why.
func TestMigrateUpNamesTheSettingThatStopsTheSessionLive(t *testing.T) {
	c := qt.New(t)
	r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
	r.exec(c, procedureFixture["sqlserver"]...)

	err := r.migrator(c, batchOf("SET NOEXEC ON;", "INSERT INTO ledger VALUES (10);")).MigrateUp(c.Context())

	c.Assert(err, qt.ErrorMatches, `(?s).*the session returns no rows, for example after SET NOEXEC ON in an earlier file.*`)
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(0))
}

// Nothing proves that a procedure wrote nothing after its own ROLLBACK, so the
// operator looks, and the repair runs the file from its first statement.
func TestRepairRunsARolledBackFileAgainLive(t *testing.T) {
	c := qt.New(t)
	r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
	r.exec(c, procedureFixture["sqlserver"]...)
	r.exec(c, "CREATE PROCEDURE outer_rows AS BEGIN BEGIN TRY INSERT INTO ledger VALUES (10); "+
		"IF OBJECT_ID('missing') IS NULL THROW 50001, 'no', 1; END TRY "+
		"BEGIN CATCH ROLLBACK; THROW; END CATCH END")
	mig := r.migrator(c, oneStatementMigration("INSERT INTO ledger VALUES (1);\n", "EXEC outer_rows;\n"))
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNotNil)
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(0))
	retry := mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})
	plain := mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1})
	r.exec(c, "CREATE TABLE missing (id INTEGER)")

	err := mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, ResumeFrom: 1, Force: true})

	c.Assert(retry, qt.ErrorMatches, `(?s).*may have left some statements in place.*`)
	c.Assert(plain, qt.ErrorMatches, `(?s).*may have left some statements in place.*`)
	c.Assert(err, qt.IsNil)
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
}

// A down migration runs in the same transaction and gets the same answer.
func TestMigrateDownRecordsAnEndedFileTransactionLive(t *testing.T) {
	c := qt.New(t)
	r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
	r.exec(c, procedureFixture["sqlserver"]...)
	r.exec(c, "CREATE PROCEDURE undo_rows AS BEGIN DELETE FROM ledger WHERE amount = 1; COMMIT; THROW 50001, 'no', 1; END")
	mig := r.migrator(c, fstest.MapFS{
		"0000000001_rows.up.sql":   {Data: []byte("INSERT INTO ledger VALUES (1);\nINSERT INTO ledger VALUES (10);\n")},
		"0000000001_rows.down.sql": {Data: []byte("EXEC undo_rows;\nDELETE FROM ledger WHERE amount = 10;\n")},
	})
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
	c.Assert(mig.MigrateDown(c.Context()), qt.IsNotNil)
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(10))
	revisions, err := mig.GetRevisions(c.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(revisions, qt.HasLen, 1)

	plain := mig.RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1})

	c.Assert(revisions[0].RollbackLeftUnknown(), qt.IsTrue, qt.Commentf("%s", revisions[0].Error))
	c.Assert(plain, qt.ErrorMatches, `(?s).*stopped while rolling back and the rollback of its transaction may have left .*`)
}

// A call that leaves the transaction open does not make a failed down migration
// one whose rollback is unknown.
func TestMigrateDownKnowsARolledBackFileLive(t *testing.T) {
	c := qt.New(t)
	r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
	r.exec(c, procedureFixture["sqlserver"]...)
	mig := r.migrator(c, fstest.MapFS{
		"0000000001_rows.up.sql":   {Data: []byte("INSERT INTO ledger VALUES (1);\n")},
		"0000000001_rows.down.sql": {Data: []byte("EXEC load_rows 10;\nDELETE FROM ledger WHERE amount = 'x';\n")},
	})
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)

	err := mig.MigrateDown(c.Context())

	c.Assert(err, qt.IsNotNil)
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(1))
	revisions, err := mig.GetRevisions(c.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(revisions, qt.HasLen, 1)
	c.Assert(revisions[0].RollbackLeftUnknown(), qt.IsFalse, qt.Commentf("%s", revisions[0].Error))
}
