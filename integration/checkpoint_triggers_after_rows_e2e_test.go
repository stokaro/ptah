//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// These tests checkpoint a history whose AFTER INSERT trigger on t1 writes a
// row of audit, with two rows in t1, carrying the rows of both tables, and
// apply the checkpoint to an empty database. A checkpoint that creates the
// trigger before the carried rows fires it on each row of t1, and the carried
// rows of audit then fail on their key halfway through the file. The trigger
// is created after the rows, as a dump orders them, so the database holds the
// rows the history left, and the trigger fires on the next row.

// mysqlTriggerHistory is the history on MySQL and MariaDB: audit numbers its
// rows itself, and the trigger writes the id of the row of t1.
const mysqlTriggerHistory = "-- +ptah no_transaction\n" +
	"CREATE TABLE t1 (id INT PRIMARY KEY, v VARCHAR(20));\n" +
	"CREATE TABLE audit (id INT AUTO_INCREMENT PRIMARY KEY, n INT);\n" +
	"CREATE TRIGGER trg1 AFTER INSERT ON t1 FOR EACH ROW INSERT INTO audit (n) VALUES (NEW.id);\n" +
	"INSERT INTO t1 (id, v) VALUES (1, 'a'), (2, 'b');\n"

// postgresTriggerHistory is the history on PostgreSQL. audit takes the id of
// the row of t1 as its own, so the checkpoint depends on no sequence.
const postgresTriggerHistory = "CREATE TABLE t1 (id integer PRIMARY KEY, v text);\n" +
	"CREATE TABLE audit (id integer PRIMARY KEY, n integer);\n" +
	"CREATE FUNCTION audit_t1() RETURNS trigger LANGUAGE plpgsql AS $$ " +
	"BEGIN INSERT INTO audit (id, n) VALUES (NEW.id, NEW.id); RETURN NEW; END $$;\n" +
	"CREATE TRIGGER trg1 AFTER INSERT ON t1 FOR EACH ROW EXECUTE FUNCTION audit_t1();\n" +
	"COMMENT ON TRIGGER trg1 ON t1 IS 'audits t1';\n" +
	"INSERT INTO t1 (id, v) VALUES (1, 'a'), (2, 'b');\n"

// checkpointWithRows writes history as the first migration of a directory,
// checkpoints it on shadow carrying the rows of t1 and audit, deletes the
// history so the directory starts at the checkpoint, and applies it to fresh.
// It answers the checkpoint's up file and the result of the apply.
func checkpointWithRows(c *qt.C, history, shadow, fresh string) (string, clirun.Result) {
	c.Helper()
	dir := c.TempDir()
	first := filepath.Join(dir, "0000000001_base.up.sql")
	c.Assert(os.WriteFile(first, []byte(history), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_base.down.sql"),
		[]byte("DROP TABLE audit;\nDROP TABLE t1;\n"), 0o600), qt.IsNil)
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	checkpoint := clirun.Run(c, clirun.Ptah, options, "migrations", "checkpoint", "--migrations-dir", dir,
		"--shadow-db", shadow, "--trust-replay-sql", "--data-table", "t1", "--data-table", "audit")
	c.Assert(checkpoint.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", checkpoint.Stdout, checkpoint.Stderr))
	up, err := os.ReadFile(filepath.Join(dir, "0000000002_checkpoint.checkpoint.up.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(os.Remove(first), qt.IsNil)
	c.Assert(os.Remove(filepath.Join(dir, "0000000001_base.down.sql")), qt.IsNil)
	hashed := clirun.Run(c, clirun.Ptah, options, "migrations", "hash", "--migrations-dir", dir)
	c.Assert(hashed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", hashed.Stdout, hashed.Stderr))

	return string(up), clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--migrations-dir", dir, "--db-url", fresh)
}

// auditAfterANewRow inserts a third row into t1 on db and answers the rows of
// audit as id:n, in id order: the two the checkpoint carried, and the one the
// trigger wrote for the new row.
func auditAfterANewRow(c *qt.C, db *sql.DB) []string {
	c.Helper()
	_, err := db.ExecContext(c.Context(), "INSERT INTO t1 (id, v) VALUES (3, 'c')")
	c.Assert(err, qt.IsNil)
	return grantRows(c, db, "SELECT CONCAT(id, ':', n) FROM audit ORDER BY id")
}

// On MySQL and MariaDB the checkpoint is marked no_transaction for the
// trigger, so a failure halfway leaves the rows written before it.
func TestMigrationsCheckpointCreatesTriggersAfterTheCarriedRowsE2E(t *testing.T) {
	for _, engine := range mysqlDevServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.dev)
			_, shadow := scratch.database(c, "ckp_trg")
			freshName, fresh := scratch.database(c, "ckp_trgf")

			up, applied := checkpointWithRows(c, mysqlTriggerHistory, shadow, fresh)

			c.Assert(up, qt.Matches, "(?s).*-- ptah:checkpoint-data audit rows=2\n.*\n\nCREATE TRIGGER `trg1` .*")
			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(scratch.databaseObjects(c, freshName), qt.Equals, "TRIGGER trg1")
			db, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, freshName))
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
			c.Assert(auditAfterANewRow(c, db), qt.DeepEquals, []string{"1:1", "2:2", "3:3"})
		})
	}
}

// On PostgreSQL the trigger function is the history's own, created with the
// schema, and the trigger with its comment follows the rows.
func TestMigrationsCheckpointCreatesTriggersAfterTheCarriedRowsOnPostgreSQLE2E(t *testing.T) {
	c := qt.New(t)
	shadow := postgresScratchURLOn(c, dbtarget.PostgreSQL, "ckp_trg")
	fresh := postgresScratchURLOn(c, dbtarget.PostgreSQL, "ckp_trgf")

	up, applied := checkpointWithRows(c, postgresTriggerHistory, shadow, fresh)

	c.Assert(up, qt.Matches,
		`(?s).*-- ptah:checkpoint-data audit rows=2\n.*\n\nCREATE TRIGGER "trg1" [^\n]*\nCOMMENT ON TRIGGER "trg1" ON "t1" IS 'audits t1';\n`)
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	db, err := sql.Open("pgx", fresh)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	c.Assert(auditAfterANewRow(c, db), qt.DeepEquals, []string{"1:1", "2:2", "3:3"})
}
