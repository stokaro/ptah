//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// writeCodeMigrations writes a migration that creates table t, and a second
// one, run without a transaction, whose up file holds code.
func writeCodeMigrations(c *qt.C, code, down string) string {
	c.Helper()
	dir := c.TempDir()
	for file, body := range map[string]string{
		"1700000001_t.up.sql":      "CREATE TABLE t (id int PRIMARY KEY, note varchar(40));\n",
		"1700000001_t.down.sql":    "DROP TABLE t;\n",
		"1700000002_code.up.sql":   "-- +ptah no_transaction\n" + code,
		"1700000002_code.down.sql": down,
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, file), []byte(body), 0o600), qt.IsNil)
	}
	return dir
}

// TestMigrationsUpCreatesAnEventWithABlockE2E runs a migration that creates a
// disabled event whose BEGIN ... END body holds two statements, on MySQL and
// MariaDB, and reads the body back. Read as no compound CREATE, the event is
// cut at its first semicolon, and migrations up refuses the END left over as
// a statement that "controls transaction state" (stokaro/ptah#7270).
func TestMigrationsUpCreatesAnEventWithABlockE2E(t *testing.T) {
	const body = "BEGIN\n  INSERT INTO t VALUES (1, 'a');\n  INSERT INTO t VALUES (2, 'b');\nEND"
	for _, engine := range singleStatementTriggerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			name, target := scratch.database(c, "event_block")
			dir := writeCodeMigrations(c, "CREATE EVENT ev ON SCHEDULE EVERY 1 DAY DISABLE DO "+body+";\n", "DROP EVENT ev;\n")

			up := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir)
			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, name))
			c.Assert(err, qt.IsNil)
			defer func() { c.Check(conn.Close(), qt.IsNil) }()
			var definition string
			c.Assert(conn.QueryRowContext(c.Context(),
				"SELECT EVENT_DEFINITION FROM information_schema.EVENTS WHERE EVENT_SCHEMA = DATABASE() AND EVENT_NAME = 'ev'").
				Scan(&definition), qt.IsNil)

			c.Assert(definition, qt.Equals, body)
		})
	}
}

// TestMigrationsUpCreatesAMariaDBAggregateFunctionE2E runs a migration that
// creates a MariaDB aggregate function and sums a column with it. Read as the
// object kind, AGGREGATE ends the compound CREATE, and migrations up refuses
// the END LOOP left over as a statement that "controls transaction state"
// (stokaro/ptah#7271).
func TestMigrationsUpCreatesAMariaDBAggregateFunctionE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MariaDBAdmin)
	name, target := scratch.database(c, "aggregate")
	dir := writeCodeMigrations(c, "CREATE AGGREGATE FUNCTION agg_sum(x INT) RETURNS INT\nBEGIN\n"+
		"  DECLARE s INT DEFAULT 0;\n  DECLARE CONTINUE HANDLER FOR NOT FOUND RETURN s;\n"+
		"  LOOP\n    FETCH GROUP NEXT ROW;\n    SET s = s + x;\n  END LOOP;\nEND;\n", "DROP FUNCTION agg_sum;\n")

	up := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir)
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, name))
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(conn.Close(), qt.IsNil) }()
	_, err = conn.ExecContext(c.Context(), "INSERT INTO t (id) VALUES (2), (3), (5)")
	c.Assert(err, qt.IsNil)
	var sum int
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT agg_sum(id) FROM t").Scan(&sum), qt.IsNil)

	c.Assert(sum, qt.Equals, 10)
}

// TestMigrationsUpAltersAnEventWithABlockE2E runs a migration that creates a
// disabled event and gives it a new BEGIN ... END body with ALTER EVENT, on
// MySQL and MariaDB, and reads the new body back. Read as no compound
// statement, the ALTER EVENT is cut at its first semicolon, and migrations up
// refuses the END left over as a statement that "controls transaction state"
// (stokaro/ptah#7281).
func TestMigrationsUpAltersAnEventWithABlockE2E(t *testing.T) {
	const body = "BEGIN\n  INSERT INTO t VALUES (3, 'c');\n  INSERT INTO t VALUES (4, 'd');\nEND"
	for _, engine := range singleStatementTriggerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			name, target := scratch.database(c, "alter_event")
			dir := writeCodeMigrations(c, "CREATE EVENT ev ON SCHEDULE EVERY 1 DAY DISABLE DO BEGIN\n"+
				"  INSERT INTO t VALUES (1, 'a');\n  INSERT INTO t VALUES (2, 'b');\nEND;\n"+
				"ALTER EVENT ev DO "+body+";\n", "DROP EVENT ev;\n")

			up := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir)
			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, name))
			c.Assert(err, qt.IsNil)
			defer func() { c.Check(conn.Close(), qt.IsNil) }()
			var definition string
			c.Assert(conn.QueryRowContext(c.Context(),
				"SELECT EVENT_DEFINITION FROM information_schema.EVENTS WHERE EVENT_SCHEMA = DATABASE() AND EVENT_NAME = 'ev'").
				Scan(&definition), qt.IsNil)

			c.Assert(definition, qt.Equals, body)
		})
	}
}
