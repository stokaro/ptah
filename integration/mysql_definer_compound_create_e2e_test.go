//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

// definerCompoundMigrationsDir writes a migration directory whose second file
// creates two triggers and a procedure, each with a DEFINER clause naming
// account as a backquoted user and host: a trigger with a BEGIN ... END body,
// a trigger whose body is one compound statement, and a procedure.
func definerCompoundMigrationsDir(c *qt.C, account string) string {
	c.Helper()
	user, host, _ := strings.Cut(account, "@")
	definer := "DEFINER=`" + user + "`@`" + host + "`"
	dir := c.TempDir()
	files := map[string]string{
		"1700000001_t.up.sql":   "CREATE TABLE t (id int PRIMARY KEY, note varchar(40));\n",
		"1700000001_t.down.sql": "DROP TABLE t;\n",
		"1700000002_code.up.sql": "-- +ptah no_transaction\n" +
			"CREATE " + definer + " TRIGGER t_bi BEFORE INSERT ON t FOR EACH ROW BEGIN\n" +
			"  SET NEW.note = 'a';\n  SET NEW.note = CONCAT(NEW.note, 'b');\nEND;\n" +
			"CREATE " + definer + " TRIGGER t_bu BEFORE UPDATE ON t FOR EACH ROW IF NEW.id > 5 THEN\n" +
			"  SET NEW.note = 'big';\nELSE\n  SET NEW.note = 'small';\nEND IF;\n" +
			"CREATE " + definer + " PROCEDURE p()\nBEGIN\n  INSERT INTO t (id) VALUES (1);\n  UPDATE t SET id = 7 WHERE id = 1;\nEND;\n",
		"1700000002_code.down.sql": "DROP PROCEDURE p;\nDROP TRIGGER t_bu;\nDROP TRIGGER t_bi;\n",
	}
	for name, body := range files {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
	}
	return dir
}

// TestMigrationsUpRunsDefinerTriggersAndProceduresWholeE2E runs a migration
// whose triggers and procedure name a DEFINER as `user`@`host` on MySQL and
// MariaDB, then fires both triggers through the procedure and an insert. Read
// as the object kind, the account's words end the compound CREATE, the first
// trigger is cut at its first semicolon, and migrations up refuses the END
// left over as a statement of its own (stokaro/ptah#7263).
func TestMigrationsUpRunsDefinerTriggersAndProceduresWholeE2E(t *testing.T) {
	for _, engine := range singleStatementTriggerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			name, target := scratch.database(c, "definer_compound")
			var account string
			c.Assert(scratch.admin.QueryRowContext(c.Context(), "SELECT CURRENT_USER()").Scan(&account), qt.IsNil)
			dir := definerCompoundMigrationsDir(c, account)

			up := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir)

			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, name))
			c.Assert(err, qt.IsNil)
			defer func() { c.Check(conn.Close(), qt.IsNil) }()
			_, err = conn.ExecContext(c.Context(), "CALL p()")
			c.Assert(err, qt.IsNil)
			_, err = conn.ExecContext(c.Context(), "INSERT INTO t (id) VALUES (2)")
			c.Assert(err, qt.IsNil)
			c.Assert(readTriggerNotes(c, conn), qt.DeepEquals, []string{"ab", "big"})
			var definers string
			c.Assert(conn.QueryRowContext(c.Context(),
				"SELECT GROUP_CONCAT(DISTINCT DEFINER) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = ?", name,
			).Scan(&definers), qt.IsNil)
			c.Assert(definers, qt.Equals, account)
		})
	}
}
