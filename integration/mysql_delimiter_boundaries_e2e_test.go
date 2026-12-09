//go:build integration

package integration_test

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// delimitedRoutines declares a procedure under `DELIMITER //` whose body ends
// in its own semicolon before the delimiter, and a function under
// `DELIMITER $$` whose END touches the delimiter, which MySQL's lexer reads as
// one name, then returns to the default delimiter for a table.
const delimitedRoutines = "-- +ptah no_transaction\n" +
	"DELIMITER //\n" +
	"CREATE PROCEDURE delimited_proc()\n" +
	"BEGIN\n" +
	"  IF 1 THEN SELECT 1; END IF;\n" +
	"END;//\n" +
	"DELIMITER $$\n" +
	"CREATE FUNCTION delimited_fn() RETURNS INT DETERMINISTIC\n" +
	"BEGIN\n" +
	"  RETURN 7;\n" +
	"END$$\n" +
	"DELIMITER ;\n" +
	"CREATE TABLE delimited_after (id int);\n"

// openBodyScript holds a procedure whose IF no END IF closes, so the block
// tracker still holds its BEGIN open at the delimiter, and a table after it.
// The delimiter ends the procedure, the server refuses it, and the table is
// never sent: read the tracker's way, the procedure and the table would go as
// one statement, and the revision would name both.
const openBodyScript = "-- +ptah no_transaction\n" +
	"DELIMITER //\n" +
	"CREATE TABLE open_before (id int)//\n" +
	"CREATE PROCEDURE open_body() BEGIN IF 1 THEN SELECT 1; END//\n" +
	"CREATE TABLE open_after (id int)//\n" +
	"DELIMITER ;\n"

// writeDelimiterMigration writes one migration whose up file is up.
func writeDelimiterMigration(c *qt.C, up string) string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "1700000001_code.up.sql"), []byte(up), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "1700000001_code.down.sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)
	return dir
}

// TestMigrationsUpEndsAStatementAtItsDeclaredDelimiterE2E applies
// delimitedRoutines through `migrations up` on MySQL and MariaDB and runs the
// function, so each routine reached the server whole and the table after the
// last directive was created.
func TestMigrationsUpEndsAStatementAtItsDeclaredDelimiterE2E(t *testing.T) {
	for _, engine := range singleStatementTriggerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			database, url := scratch.database(c, "delimited")
			dir := writeDelimiterMigration(c, delimitedRoutines)

			up := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", dir)

			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, database))
			c.Assert(err, qt.IsNil)
			defer func() { c.Check(conn.Close(), qt.IsNil) }()
			var routines string
			c.Assert(conn.QueryRowContext(c.Context(),
				"SELECT GROUP_CONCAT(ROUTINE_NAME ORDER BY ROUTINE_NAME) FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = DATABASE()",
			).Scan(&routines), qt.IsNil)
			c.Assert(routines, qt.Equals, "delimited_fn,delimited_proc")
			var seven int
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT delimited_fn()").Scan(&seven), qt.IsNil)
			c.Assert(seven, qt.Equals, 7)
			var tables int
			c.Assert(conn.QueryRowContext(c.Context(),
				"SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'delimited_after'",
			).Scan(&tables), qt.IsNil)
			c.Assert(tables, qt.Equals, 1)
		})
	}
}

// TestMigrationsUpSendsNoStatementPastItsDeclaredDelimiterE2E applies
// openBodyScript and reads the revision it leaves: one statement applied of
// three, and the failed statement the procedure alone.
func TestMigrationsUpSendsNoStatementPastItsDeclaredDelimiterE2E(t *testing.T) {
	for _, engine := range singleStatementTriggerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			database, url := scratch.database(c, "open_body")
			dir := writeDelimiterMigration(c, openBodyScript)

			up := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", dir)

			c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, database))
			c.Assert(err, qt.IsNil)
			defer func() { c.Check(conn.Close(), qt.IsNil) }()
			var applied, total int
			var failed string
			c.Assert(conn.QueryRowContext(c.Context(),
				"SELECT applied, total, COALESCE(error_stmt, '') FROM schema_migrations",
			).Scan(&applied, &total, &failed), qt.IsNil)
			c.Assert(fmt.Sprintf("%d/%d %s", applied, total, failed), qt.Equals,
				"1/3 CREATE PROCEDURE open_body() BEGIN IF 1 THEN SELECT 1; END")
		})
	}
}
