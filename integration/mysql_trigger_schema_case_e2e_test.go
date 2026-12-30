//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// A trigger whose name carries its table's schema in another letter case is
// read on a server that folds names as the server creates it: in the table's
// schema (stokaro/ptah#6861). `schema apply` reads the setting before it reads
// the file. A server started with lower_case_table_names=0 refuses the
// statement with ERROR 1435, and so does Ptah, saying how to write it.

// triggerSchemaCase declares u and a trigger on it named with %[1]s, the
// database in upper case, and u qualified with %[2]s, the database as held.
const triggerSchemaCase = "CREATE TABLE u (id INT NOT NULL, v INT, PRIMARY KEY (id));\n" +
	"CREATE TRIGGER `%[1]s`.`trg_q` BEFORE INSERT ON `%[2]s`.`u` FOR EACH ROW SET NEW.v = 1;\n"

// triggersOf is each trigger of database as `name table`, in name order.
func triggersOf(c *qt.C, scratch mysqlScratch, database string) []string {
	c.Helper()
	rows, err := scratch.admin.QueryContext(c.Context(), `SELECT CONCAT(TRIGGER_NAME, ' ', EVENT_OBJECT_TABLE)
		FROM information_schema.TRIGGERS WHERE CAST(TRIGGER_SCHEMA AS BINARY) = CAST(? AS BINARY) ORDER BY TRIGGER_NAME`, database)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var triggers []string
	for rows.Next() {
		var trigger string
		c.Assert(rows.Scan(&trigger), qt.IsNil)
		triggers = append(triggers, trigger)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return triggers
}

// On a server that folds names the apply creates trg_q on u in the database,
// an insert takes the value the trigger sets, and the next plan finds nothing
// to change.
func TestSchemaApplyMySQLFamilyTriggerSchemaCaseE2E_HappyPath(t *testing.T) {
	for _, server := range foldedScopeServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, server.server)
			database, url := scratch.builtAs(c, "trgcase", "CREATE TABLE u (id INT NOT NULL PRIMARY KEY, v INT);\n")
			declared := writeSchema(c, "schema.sql", fmt.Sprintf(triggerSchemaCase, strings.ToUpper(database), database))

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
				"schema", "apply", "--db-url", url, "--schema-file", declared, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(triggersOf(c, scratch, database), qt.DeepEquals, []string{"trg_q u"})
			// #nosec G202 -- the database is a name this test created.
			_, err := scratch.admin.ExecContext(c.Context(), "INSERT INTO `"+database+"`.u (id) VALUES (1)")
			c.Assert(err, qt.IsNil)
			var value int
			// #nosec G202 -- the database is a name this test created.
			c.Assert(scratch.admin.QueryRowContext(c.Context(), "SELECT v FROM `"+database+"`.u WHERE id = 1").Scan(&value), qt.IsNil)
			c.Assert(value, qt.Equals, 1)
			again := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
				"schema", "apply", "--db-url", url, "--schema-file", declared, "--dry-run")
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}

// ptah-compat reads the file by the target's folding too: on a server that
// folds names `schema apply --to file://...` creates trg_q on u, and the next
// plan finds nothing to change. Read with no folding, the file was refused
// with "no connection said whether this one does". The dev database rehearses
// the plan, and a trigger body runs there only on SQL the run trusts.
func TestSchemaApplyCompatMySQLFamilyTriggerSchemaCaseE2E_HappyPath(t *testing.T) {
	for _, server := range foldedScopeServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, server.server)
			database, url := scratch.builtAs(c, "trgcase", "CREATE TABLE u (id INT NOT NULL PRIMARY KEY, v INT);\n")
			_, devURL := scratch.database(c, "trgdev")
			declared := writeSchema(c, "schema.sql", fmt.Sprintf(triggerSchemaCase, strings.ToUpper(database), database))
			options := clirun.Options{
				Dir: c.TempDir(), Timeout: time.Minute, Env: append(clirun.WithoutPtahVariables(os.Environ()), "PTAH_TRUST_REPLAY_SQL=1"),
			}

			applied := clirun.Run(c, clirun.Compat, options,
				"schema", "apply", "--url", url, "--to", "file://"+declared, "--dev-url", devURL, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(triggersOf(c, scratch, database), qt.DeepEquals, []string{"trg_q u"})
			again := clirun.Run(c, clirun.Compat, options,
				"schema", "apply", "--url", url, "--to", "file://"+declared, "--dev-url", devURL, "--dry-run")
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made")
		})
	}
}

// On a server that keeps names apart the apply is refused before anything is
// planned, and the database holds no trigger.
func TestSchemaApplyMySQLFamilyTriggerSchemaCaseE2E_FailurePath(t *testing.T) {
	for _, server := range exactScopeServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, server.server)
			database, url := scratch.builtAs(c, "trgcase", "CREATE TABLE u (id INT NOT NULL PRIMARY KEY, v INT);\n")
			upper := strings.ToUpper(database)
			declared := writeSchema(c, "schema.sql", fmt.Sprintf(triggerSchemaCase, upper, database))

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
				"schema", "apply", "--db-url", url, "--schema-file", declared, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stderr, qt.Contains, fmt.Sprintf(
				"trigger `%[1]s`.`trg_q` is in schema %[1]s and its table `%[2]s`.`u` in schema %[2]s; a trigger has to be in its table's schema, "+
					"so write the trigger's name alone or qualify it with %[2]s; the two differ only in letter case, "+
					"and this server keeps such names apart", upper, database))
			c.Assert(triggersOf(c, scratch, database), qt.IsNil)
		})
	}
}
