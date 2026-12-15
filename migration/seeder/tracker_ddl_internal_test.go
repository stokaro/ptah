package seeder

// White-box testing required: the statement that creates the tracker table
// leaves nothing behind but the table, so without a live server of each engine
// the only place to read which spelling SQL Server and Oracle are sent is
// trackerDDL, and the name it is sent with is trackerTableIn: an offline
// engine that folds no name stores a bare name and a quoted one alike.
// integration/seed_tracker_e2e_test.go runs both spellings through the shipped
// binary against live servers.

import (
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
)

// TestTrackerDDL_SQLServerGuardsWithObjectIDAndStoresDatetime2 pins both
// defects stokaro/ptah#3287 found on SQL Server. T-SQL refuses CREATE TABLE IF
// NOT EXISTS at parse time with Msg 156, before any seed file is read. Behind
// that, TIMESTAMP is rowversion, so recording the first seed fails with Msg 273.
func TestTrackerDDL_SQLServerGuardsWithObjectIDAndStoresDatetime2(t *testing.T) {
	c := qt.New(t)

	ddl := trackerDDL(platform.SQLServer, "schema_seeds")

	c.Assert(ddl, qt.Not(qt.Contains), "IF NOT EXISTS")
	c.Assert(ddl, qt.Not(qt.Contains), "TIMESTAMP")
	c.Assert(ddl, qt.Equals, `IF OBJECT_ID(N'schema_seeds', N'U') IS NULL
BEGIN
    CREATE TABLE schema_seeds (
        seed_path VARCHAR(512) PRIMARY KEY,
        env VARCHAR(128) NOT NULL,
        checksum CHAR(64) NOT NULL,
        applied_at DATETIME2 NOT NULL
    )
END`)
}

// TestTrackerDDL_OracleCreatesFromAPLSQLBlock pins the Oracle half of
// stokaro/ptah#3287. Oracle 21 refuses CREATE TABLE IF NOT EXISTS with
// ORA-00922, so the tracker is created from a block that ignores ORA-00955 and
// raises every other error.
func TestTrackerDDL_OracleCreatesFromAPLSQLBlock(t *testing.T) {
	c := qt.New(t)

	ddl := trackerDDL(platform.Oracle, "schema_seeds")

	c.Assert(ddl, qt.Not(qt.Contains), "IF NOT EXISTS")
	c.Assert(ddl, qt.Equals, `BEGIN
    EXECUTE IMMEDIATE 'CREATE TABLE schema_seeds (
        seed_path VARCHAR(512) PRIMARY KEY,
        env VARCHAR(128) NOT NULL,
        checksum CHAR(64) NOT NULL,
        applied_at TIMESTAMP NOT NULL
    )';
EXCEPTION
    WHEN OTHERS THEN
        IF SQLCODE != -955 THEN
            RAISE;
        END IF;
END;`)
}

// TestTrackerDDL_PortableDialectsKeepTheIfNotExistsGuard is the control for the
// two tests above: the dialects that accept the portable statement are still
// sent it.
func TestTrackerDDL_PortableDialectsKeepTheIfNotExistsGuard(t *testing.T) {
	for _, dialect := range []string{
		platform.Postgres,
		platform.MySQL,
		platform.MariaDB,
		platform.SQLite,
		platform.CockroachDB,
		platform.YugabyteDB,
	} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(trackerDDL(dialect, "schema_seeds"), qt.Equals, `CREATE TABLE IF NOT EXISTS schema_seeds (
    seed_path VARCHAR(512) PRIMARY KEY,
    env VARCHAR(128) NOT NULL,
    checksum CHAR(64) NOT NULL,
    applied_at TIMESTAMP NOT NULL
)`)
		})
	}
}

// TestTrackerDDL_SQLServerNamesTheQualifiedTable puts a qualified name in both
// places the SQL Server statement names the table: the identifier, and the
// string OBJECT_ID reads, where a single quote in the name is doubled.
func TestTrackerDDL_SQLServerNamesTheQualifiedTable(t *testing.T) {
	c := qt.New(t)

	ddl := trackerDDL(platform.SQLServer, "[o'k].[schema_seeds]")

	c.Assert(ddl, qt.Equals, `IF OBJECT_ID(N'[o''k].[schema_seeds]', N'U') IS NULL
BEGIN
    CREATE TABLE [o'k].[schema_seeds] (
        seed_path VARCHAR(512) PRIMARY KEY,
        env VARCHAR(128) NOT NULL,
        checksum CHAR(64) NOT NULL,
        applied_at DATETIME2 NOT NULL
    )
END`)
}

// TestSavepointStatements_SpellsWhatEachEngineTakes pins the statements that
// bracket one seed file under --idempotent.
//
// The portable spelling reached every engine, and two refuse it. Measured:
// SQL Server answers SAVEPOINT with `Could not find stored procedure
// 'SAVEPOINT'` (2812) and RELEASE SAVEPOINT with Msg 102; Oracle answers
// RELEASE SAVEPOINT with ORA-00900 (stokaro/ptah#3330).
func TestSavepointStatements_SpellsWhatEachEngineTakes(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		create   string
		rollback string
		release  string
	}{
		{
			name:     "sqlserver has its own pair and no release",
			dialect:  platform.SQLServer,
			create:   "SAVE TRANSACTION ptah_seed_file",
			rollback: "ROLLBACK TRANSACTION ptah_seed_file",
			release:  "",
		},
		{
			name:     "oracle takes the portable pair and no release",
			dialect:  platform.Oracle,
			create:   "SAVEPOINT ptah_seed_file",
			rollback: "ROLLBACK TO SAVEPOINT ptah_seed_file",
			release:  "",
		},
		{
			name:     "postgres takes all three",
			dialect:  platform.Postgres,
			create:   "SAVEPOINT ptah_seed_file",
			rollback: "ROLLBACK TO SAVEPOINT ptah_seed_file",
			release:  "RELEASE SAVEPOINT ptah_seed_file",
		},
		{
			name:     "mysql takes all three",
			dialect:  platform.MySQL,
			create:   "SAVEPOINT ptah_seed_file",
			rollback: "ROLLBACK TO SAVEPOINT ptah_seed_file",
			release:  "RELEASE SAVEPOINT ptah_seed_file",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			got := savepointStatements(tt.dialect)
			c.Assert(got.create, qt.Equals, tt.create)
			c.Assert(got.rollback, qt.Equals, tt.rollback)
			c.Assert(got.release, qt.Equals, tt.release)
		})
	}
}

// TestTrackerTableIn_QuotesTheLedger pins the name every tracker statement
// writes: quoted, so the server stores schema_seeds as written. Oracle stores
// a bare schema_seeds as SCHEMA_SEEDS, which the reader does not leave out by
// name, and a plan then drops the ledger.
func TestTrackerTableIn_QuotesTheLedger(t *testing.T) {
	tests := []struct {
		name, dialect, metadataSchema, want string
	}{
		{name: "Oracle", dialect: platform.Oracle, want: `"schema_seeds"`},
		{name: "PostgreSQL", dialect: platform.Postgres, want: `"schema_seeds"`},
		{name: "SQL Server in its metadata schema", dialect: platform.SQLServer, metadataSchema: "dbo", want: "[dbo].[schema_seeds]"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := trackerTableIn(test.dialect, test.metadataSchema)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestTrackerDDL_OracleCreatesTheQuotedLedger is the statement Oracle receives
// for the name trackerTableIn gives: the quoted name inside the block's
// literal, where a double quote needs no escape.
func TestTrackerDDL_OracleCreatesTheQuotedLedger(t *testing.T) {
	c := qt.New(t)

	ddl := trackerDDL(platform.Oracle, trackerTableIn(platform.Oracle, ""))

	c.Assert(ddl, qt.Contains, `EXECUTE IMMEDIATE 'CREATE TABLE "schema_seeds" (`)
}

// TestFoldedLedgerRefusal_NamesTheSchema pins the rename the refusal names: in
// the schema the connection keeps Ptah's tables in where it names one, since a
// rename run in another schema finds no such table, and with an unqualified
// new name, which Oracle requires of RENAME TO.
func TestFoldedLedgerRefusal_NamesTheSchema(t *testing.T) {
	tests := []struct {
		name, schema, want string
	}{
		{name: "the connection's own schema", want: `found seed ledger SCHEMA_SEEDS, which an unquoted name created, and no ` +
			`"schema_seeds", where this run keeps and reads it: rename the table with ALTER TABLE SCHEMA_SEEDS RENAME TO ` +
			`"schema_seeds" to keep using its records; or drop it to start a new ledger, which applies every seed again`},
		{name: "a metadata schema", schema: "PTAH_META", want: `found seed ledger "PTAH_META".SCHEMA_SEEDS, which an unquoted ` +
			`name created, and no "PTAH_META"."schema_seeds", where this run keeps and reads it: rename the table with ` +
			`ALTER TABLE "PTAH_META".SCHEMA_SEEDS RENAME TO "schema_seeds" to keep using its records; or drop it to ` +
			`start a new ledger, which applies every seed again`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := foldedLedgerRefusal(platform.Oracle, test.schema, "SCHEMA_SEEDS")

			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(test.want))
		})
	}
}
