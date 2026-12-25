//go:build integration

package migrator_test

import (
	"fmt"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/migrator"
)

// These tests run the statements a *migrator.ChecksumMismatchError carries on the
// engine they were rendered for. A person runs them by hand, so they have to be
// complete: ClickHouse takes an ALTER TABLE ... UPDATE and a setting after it, and
// PostgreSQL needs the schema of the history.

// checksumRoundTrip applies three files, edits the second and checks that the next
// run is refused. It then runs the statement the refusal carries and checks that
// the history reads as applied.
func checksumRoundTrip(c *qt.C, conn *dbschema.DatabaseConnection, f respellFixture) {
	c.Helper()
	fsys := respellDirectory(f, [3]string{"1", "2", "3"})
	c.Assert(newRespellMigrator(c, conn, f, fsys).MigrateUp(c.Context()), qt.IsNil)
	edited := "2_b.up.sql"
	fsys[edited] = &fstest.MapFile{Data: append([]byte("-- a comment written later\n"), fsys[edited].Data...)}

	var mismatch *migrator.ChecksumMismatchError
	c.Assert(newRespellMigrator(c, conn, f, fsys).MigrateUp(c.Context()), qt.ErrorAs, &mismatch)
	c.Assert(mismatch.RevisionKey, qt.Equals, "2")
	c.Assert(mismatch.Statements, qt.HasLen, 1)
	c.Assert(strings.Contains(mismatch.Statements[0], mismatch.Computed), qt.IsTrue)

	_, err := conn.ExecContext(c.Context(), mismatch.Statements[0])
	c.Assert(err, qt.IsNil, qt.Commentf("statement: %s", mismatch.Statements[0]))

	_, err = newRespellMigrator(c, conn, f, fsys).VerifyAppliedChecksums(c.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(newRespellMigrator(c, conn, f, fsys).MigrateUp(c.Context()), qt.IsNil)
}

func TestChecksumMismatchStatements_PostgreSQL(t *testing.T) {
	c := qt.New(t)
	conn := connectPlacement(c, newPlacementDatabase(c, ""))
	checksumRoundTrip(c, conn, respellFixture{
		createTable: "CREATE TABLE %s (id integer PRIMARY KEY)",
		dropTable:   "DROP TABLE %s",
		suffix:      "pg",
	})
}

func TestChecksumMismatchStatements_MySQL(t *testing.T) {
	c := qt.New(t)
	conn, err := dbschema.ConnectToDatabase(c.Context(), mySQLFamilyTestURL(t, "mysql", dbtarget.MySQL))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	suffix := fmt.Sprint(time.Now().UnixNano())
	f := respellFixture{
		createTable:   "CREATE TABLE %s (id integer PRIMARY KEY)",
		dropTable:     "DROP TABLE %s",
		revisionTable: "checksum_revisions_" + suffix,
		suffix:        suffix,
	}
	defer dropRespellTables(c, conn, f, "DROP TABLE IF EXISTS %s")
	checksumRoundTrip(c, conn, f)
}

func TestChecksumMismatchStatements_ClickHouse(t *testing.T) {
	c := qt.New(t)
	conn, err := dbschema.ConnectToDatabase(c.Context(), dbtarget.URL(t, dbtarget.ClickHouse))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	suffix := fmt.Sprint(time.Now().UnixNano())
	f := respellFixture{
		createTable:   "CREATE TABLE %s (id Int32) ENGINE = MergeTree ORDER BY id",
		dropTable:     "DROP TABLE %s SYNC",
		revisionTable: "checksum_revisions_" + suffix,
		suffix:        suffix,
	}
	defer dropRespellTables(c, conn, f, "DROP TABLE IF EXISTS %s SYNC")
	checksumRoundTrip(c, conn, f)
}
