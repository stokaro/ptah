//go:build integration

package migrator_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/migrator"
)

// MySQL and MariaDB commit the file transaction at a schema statement, and with
// it the mark that the statement is about to run. What the row says after the
// server refused the statement decides whether the rest of the file can run.

// refusedSchemaStatements are statements the server refuses, with the
// statement that takes their place in the corrected file.
var refusedSchemaStatements = []struct {
	name      string
	refused   string
	corrected string
	answer    string
}{
	{
		name: "a syntax error", refused: "ALTER TABLE a ADD COLUM b INT", corrected: "ALTER TABLE a ADD COLUMN b INT",
		answer: "(1064|4161)",
	},
	{
		name: "an existing table", refused: "CREATE TABLE ledger (b INT)", corrected: "ALTER TABLE a ADD COLUMN b INT",
		answer: "1050",
	},
	{
		name: "an existing column", refused: "ALTER TABLE a ADD COLUMN b INT, ADD COLUMN id INT",
		corrected: "ALTER TABLE a ADD COLUMN b INT", answer: "1060",
	},
	{
		name: "a NULL in the column", refused: "ALTER TABLE ledger MODIFY note INT NOT NULL",
		corrected: "ALTER TABLE a ADD COLUMN b INT", answer: "(1138|1265)",
	},
	{
		name: "a duplicate key", refused: "CREATE UNIQUE INDEX by_amount ON ledger (amount)",
		corrected: "ALTER TABLE a ADD COLUMN b INT", answer: "1062",
	},
}

// refusedSchemaFile is a file whose third statement is statement. The row that
// the second one writes says whether the file ran it twice.
func refusedSchemaFile(statement string) fstest.MapFS {
	return fstest.MapFS{
		"0000000001_a.up.sql": {Data: []byte("CREATE TABLE a (id INT PRIMARY KEY);\n" +
			"INSERT INTO ledger (amount) VALUES (100);\n" + statement + ";\nCREATE TABLE c (id INT);\n")},
		"0000000001_a.down.sql": {Data: []byte("DROP TABLE c;\nDROP TABLE a;\n")},
	}
}

func newRefusedSchemaTarget(c *qt.C, t *testing.T, engine repeatableEngine) *repeatableEngineTarget {
	c.Helper()
	r := newRepeatableEngineTarget(c, t, engine)
	r.exec(c, "CREATE TABLE ledger (amount INT, note INT)")
	r.exec(c, "INSERT INTO ledger (amount) VALUES (1), (1)")
	return r
}

// A refusal leaves a failed statement with the server's error, and the retry
// of the corrected file runs the rest of it.
func TestMigrateUpRetriesARefusedSchemaStatementLive(t *testing.T) {
	for _, engine := range []repeatableEngine{repeatableMySQL, repeatableMariaDB} {
		for _, test := range refusedSchemaStatements {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				r := newRefusedSchemaTarget(c, t, engine)
				failing := r.migrator(c, refusedSchemaFile(test.refused))
				c.Assert(failing.MigrateUp(c.Context()), qt.ErrorMatches, `(?s).*Error `+test.answer+` .*`)
				revisions, err := failing.GetRevisions(c.Context())
				c.Assert(err, qt.IsNil)
				c.Assert(revisions, qt.HasLen, 1)
				c.Assert(revisions[0].State, qt.Equals, "failed")
				c.Assert(revisions[0].StatementOutcomeUnknown(), qt.IsFalse)
				c.Assert(revisions[0].Error, qt.Matches, `(?s).*Error `+test.answer+` .*`)

				err = r.migrator(c, refusedSchemaFile(test.corrected)).
					MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

				c.Assert(err, qt.IsNil)
				c.Assert(r.columns(c, "a"), qt.Equals, 2)
				c.Assert(r.columns(c, "c"), qt.Equals, 1)
				c.Assert(r.ledgerTotal(c), qt.Equals, int64(102))
			})
		}
	}
}

// Repair finishes the same file from the statement the row names.
func TestRepairResumesARefusedSchemaStatementLive(t *testing.T) {
	for _, engine := range []repeatableEngine{repeatableMySQL, repeatableMariaDB} {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRefusedSchemaTarget(c, t, engine)
			failing := r.migrator(c, refusedSchemaFile("ALTER TABLE a ADD COLUM b INT"))
			c.Assert(failing.MigrateUp(c.Context()), qt.IsNotNil)
			revisions, err := failing.GetRevisions(c.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(revisions, qt.HasLen, 1)

			err = r.migrator(c, refusedSchemaFile("ALTER TABLE a ADD COLUMN b INT")).
				RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 1, ResumeFrom: revisions[0].Applied + 1})

			c.Assert(err, qt.IsNil)
			c.Assert(r.columns(c, "a"), qt.Equals, 2)
			c.Assert(r.columns(c, "c"), qt.Equals, 1)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(102))
		})
	}
}

// MariaDB drops the tables of a list one by one, so its error does not say what
// is gone. The row keeps the error and refuses to run the statement again.
func TestMigrateUpKeepsAPartlyRefusedDropUnknownLive(t *testing.T) {
	c := qt.New(t)
	r := newRefusedSchemaTarget(c, t, repeatableMariaDB)
	mig := r.migrator(c, refusedSchemaFile("DROP TABLE a, missing"))

	c.Assert(mig.MigrateUp(c.Context()), qt.ErrorMatches, `(?s).*Error 1051 .*`)

	c.Assert(r.columns(c, "a"), qt.Equals, 0)
	revisions, err := mig.GetRevisions(c.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(revisions, qt.HasLen, 1)
	c.Assert(revisions[0].StatementOutcomeUnknown(), qt.IsTrue)
	c.Assert(revisions[0].Error, qt.Matches, `(?s)the server's error does not say whether the statement took effect: .*1051.*`)
	c.Assert(mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true}), qt.ErrorMatches,
		`(?s).*cannot resume automatically: the outcome of statement 3 is unknown; .*`)
}

// MySQL drops all tables of a list or none, so the same error is a refusal.
func TestMigrateUpRetriesARefusedDropOfSeveralTablesLive(t *testing.T) {
	c := qt.New(t)
	r := newRefusedSchemaTarget(c, t, repeatableMySQL)
	mig := r.migrator(c, refusedSchemaFile("DROP TABLE a, missing"))

	c.Assert(mig.MigrateUp(c.Context()), qt.ErrorMatches, `(?s).*Error 1051 .*`)

	c.Assert(r.columns(c, "a"), qt.Equals, 1)
	revisions, err := mig.GetRevisions(c.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(revisions, qt.HasLen, 1)
	c.Assert(revisions[0].State, qt.Equals, "failed")
	r.exec(c, "CREATE TABLE missing (id INT)")
	c.Assert(mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true}), qt.IsNil)
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(102))
}
