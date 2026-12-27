//go:build integration

package integration_test

import (
	"database/sql"
	"testing"

	qt "github.com/frankban/quicktest"
)

// sqlServerSequenceState answers the start, the counter and the increment of
// dbo.s in the database at url.
func sqlServerSequenceState(c *qt.C, url string) []string {
	c.Helper()
	return sqlServerColumnTexts(c, url, "SELECT CONCAT_WS(' ', CAST(start_value AS bigint), CAST(current_value AS bigint), CAST(increment AS bigint)) "+
		"FROM sys.sequences WHERE object_id = OBJECT_ID(N'dbo.s')")
}

// sqlServerUsedSequence holds dbo.s with a start of 1000 and three values
// issued, so that its counter is at 1002.
func sqlServerUsedSequence(c *qt.C) string {
	c.Helper()
	return sqlServerTableOf(c, "CREATE SEQUENCE dbo.s AS int START WITH 1000",
		"CREATE TABLE dbo.issued (n int PRIMARY KEY)",
		"INSERT INTO dbo.issued VALUES (NEXT VALUE FOR dbo.s)",
		"INSERT INTO dbo.issued VALUES (NEXT VALUE FOR dbo.s)",
		"INSERT INTO dbo.issued VALUES (NEXT VALUE FOR dbo.s)")
}

const sqlServerIssuedTable = "CREATE TABLE dbo.issued (n int PRIMARY KEY);\nGO\n"

// TestApplySQLServerSequenceStartE2E applies a declared start below, at and
// above the counter. RESTART WITH also sets the next value, so a start the
// counter has reached plans nothing, and a start it has not reached moves it
// forward and is held after that.
func TestApplySQLServerSequenceStartE2E(t *testing.T) {
	tests := []struct {
		name, declared, stdout string
		want                   []string
	}{
		{name: "below the counter", declared: "START WITH 1", stdout: "Schema is synced, no changes to be made.\n", want: []string{"1000 1002 1"}},
		{name: "at the counter", declared: "START WITH 1002", stdout: "Schema is synced, no changes to be made.\n", want: []string{"1000 1002 1"}},
		{name: "above the counter", declared: "START WITH 5000", stdout: "so that it issues 5000 next, unless the counter has reached 5000", want: []string{"5000 5000 1"}},
		{name: "above the counter with another option", declared: "START WITH 5000 INCREMENT BY 2", stdout: "RESTART WITH 5000 INCREMENT BY 2", want: []string{"5000 5000 2"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerUsedSequence(c)
			file := sqlServerSchemaFile(c, sqlServerIssuedTable+"CREATE SEQUENCE dbo.s AS int "+test.declared+";\n")
			apply := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}

			applied := runPtahIn(c, apply...)
			again := runPtahIn(c, apply...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Contains, test.stdout)
			c.Assert(sqlServerSequenceState(c, database), qt.DeepEquals, test.want)
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
		})
	}
}

func TestSQLServerSequenceReversalKeepsIssuedValuesE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerUsedSequence(c)
	file := sqlServerSchemaFile(c, sqlServerIssuedTable+"CREATE SEQUENCE dbo.s AS int START WITH 1000 INCREMENT BY -1;\n")

	refused := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")

	c.Assert(refused.ExitCode, qt.Equals, 2, historyComment(refused))
	c.Assert(refused.Stderr, qt.Contains, "cannot reverse direction without a new START WITH")
	c.Assert(sqlServerSequenceState(c, database), qt.DeepEquals, []string{"1000 1002 1"})
}

// TestSQLServerRestartMigrationRunsOnAUsedDatabaseE2E plans a restart at 5000
// on a database whose counter is at 1002, and runs the migration on one whose
// counter is at 7000. The counter stays, the other option of the same
// statement changes, and the rollback leaves the counter as well.
func TestSQLServerRestartMigrationRunsOnAUsedDatabaseE2E(t *testing.T) {
	c := qt.New(t)
	planned := sqlServerUsedSequence(c)
	used := sqlServerUsedSequence(c)
	db, err := sql.Open("sqlserver", used)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	declaredSQLServerExec(c, db, "ALTER SEQUENCE dbo.s RESTART WITH 7000", "INSERT INTO dbo.issued VALUES (NEXT VALUE FOR dbo.s)")
	file := sqlServerSchemaFile(c, sqlServerIssuedTable+"CREATE SEQUENCE dbo.s AS int START WITH 5000 INCREMENT BY 2;\n")
	migrations := sqlServerGeneratedMigration(c, planned, []string{"--schema-file", file})

	sqlServerMigrationsUp(c, used, migrations)

	c.Assert(sqlServerSequenceState(c, used), qt.DeepEquals, []string{"7000 7000 2"})
	sqlServerSyncedWith(c, used, []string{"--schema-file", file})
	rolledBack := runPtahIn(c, "migrations", "down", "--db-url", used, "--migrations-dir", migrations, "--target", "0", "--confirm")
	c.Assert(rolledBack.ExitCode, qt.Equals, 0, historyComment(rolledBack))
	c.Assert(sqlServerSequenceState(c, used), qt.DeepEquals, []string{"7000 7000 1"})
}

// TestSQLServerSequenceTypeE2E compares the type of a sequence under its names:
// the inspected document says integer where the catalog says int. Another type
// is refused before a statement runs, since ALTER SEQUENCE takes none.
func TestSQLServerSequenceTypeE2E(t *testing.T) {
	t.Run("the inspected document is in sync", func(t *testing.T) {
		c := qt.New(t)
		database := sqlServerTableOf(c, "CREATE SEQUENCE dbo.s AS int START WITH 1", "CREATE SEQUENCE dbo.b", "CREATE SEQUENCE dbo.m AS smallint")
		inspected := runPtahIn(c, "schema", "inspect", "--db-url", database)
		c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
		file := writeSchema(c, "schema.hcl", inspected.Stdout)

		again := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")

		c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
	})
	t.Run("another type", func(t *testing.T) {
		c := qt.New(t)
		database := sqlServerTableOf(c, "CREATE SEQUENCE dbo.s AS int START WITH 1")
		file := sqlServerSchemaFile(c, "CREATE SEQUENCE dbo.s AS bigint START WITH 1;\nGO\nCREATE TABLE dbo.t (id int);\n")

		refused := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")

		c.Assert(refused.ExitCode, qt.Equals, 2, historyComment(refused))
		c.Assert(refused.Stderr, qt.Contains, "sequence dbo.s cannot change its type (int -> bigint)")
		c.Assert(sqlServerColumnTexts(c, database, "SELECT name FROM sys.tables"), qt.HasLen, 0)
	})
}

// TestSQLServerWideSequenceDoesNotStopTheReadE2E reads a database that holds a
// sequence counting past the 64-bit range beside one that does not.
func TestSQLServerWideSequenceDoesNotStopTheReadE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE SEQUENCE dbo.s AS int START WITH 1", "CREATE SEQUENCE dbo.wide AS decimal(38,0) START WITH 1")

	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")

	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Contains, "CREATE SEQUENCE [dbo].[s] AS int")
	c.Assert(inspected.Stderr, qt.Contains, "wide")
}
