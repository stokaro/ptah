//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// relationKind is the kind information_schema reports for the relation name
// in database, BASE TABLE or VIEW.
func relationKind(c *qt.C, scratch mysqlScratch, database, name string) string {
	c.Helper()
	var kind string
	c.Assert(scratch.admin.QueryRowContext(c.Context(),
		"SELECT TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?", database, name).Scan(&kind), qt.IsNil)
	return kind
}

// applySchemaFile runs `ptah schema apply` of desired against url with args.
func applySchemaFile(c *qt.C, url, desired string, args ...string) clirun.Result {
	c.Helper()
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte(desired), 0o600), qt.IsNil)
	return clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
		append([]string{"schema", "apply", "--db-url", url, "--schema-file", file}, args...)...)
}

// A desired schema that turns a view into a table of the same name applies on
// MySQL and MariaDB: the plan drops the view before it creates the table, which
// both servers refuse with Error 1050 while the view holds the name. The table
// t the view read stays, with its row. The test reads the kind of v back, and
// the next plan finds nothing to change.
func TestSchemaApplyMySQLFamilyViewBecomesTableE2E(t *testing.T) {
	const desired = "CREATE TABLE t (id INT PRIMARY KEY);\nCREATE TABLE v (id INT PRIMARY KEY, note VARCHAR(20));\n"
	for _, engine := range mysqlServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.admin)
			database, url := scratch.builtAs(c, "view_handover",
				"CREATE TABLE t (id INT PRIMARY KEY);\nINSERT INTO t VALUES (1);\nCREATE VIEW v AS SELECT id FROM t;\n")

			applied := applySchemaFile(c, url, desired, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(relationKind(c, scratch, database, "v"), qt.Equals, "BASE TABLE")
			var rows int
			c.Assert(scratch.admin.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM `"+database+"`.t").Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, 1)
			again := applySchemaFile(c, url, desired, "--dry-run")
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}

// The other direction: a table that becomes a view of the same name. The plan
// drops the foreign key another table holds on it and then the table, whose
// trigger goes with it, before it creates the view, which both servers refuse
// with Error 1050 while the table holds the name. The test reads the kind of v
// and the keys of c back, and the next plan finds nothing to change.
func TestSchemaApplyMySQLFamilyTableBecomesViewE2E(t *testing.T) {
	const desired = "CREATE TABLE t (id INT PRIMARY KEY);\nCREATE TABLE c (id INT PRIMARY KEY, v_id INT);\n" +
		"CREATE VIEW v AS SELECT id FROM t;\n"
	for _, engine := range mysqlServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.admin)
			database, url := scratch.builtAs(c, "table_handover",
				"CREATE TABLE t (id INT PRIMARY KEY);\nINSERT INTO t VALUES (1);\nCREATE TABLE v (id INT PRIMARY KEY);\n"+
					"CREATE TABLE c (id INT PRIMARY KEY, v_id INT, CONSTRAINT c_v_fk FOREIGN KEY (v_id) REFERENCES v (id));\n"+
					"CREATE TRIGGER v_audit BEFORE INSERT ON v FOR EACH ROW SET NEW.id = NEW.id;\n")

			applied := applySchemaFile(c, url, desired, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(relationKind(c, scratch, database, "v"), qt.Equals, "VIEW")
			var keys int
			c.Assert(scratch.admin.QueryRowContext(c.Context(),
				"SELECT COUNT(*) FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_SCHEMA = ?", database).Scan(&keys), qt.IsNil)
			c.Assert(keys, qt.Equals, 0)
			again := applySchemaFile(c, url, desired, "--dry-run")
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}
