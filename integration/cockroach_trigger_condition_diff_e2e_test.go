//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// cockroachTriggerFile is a CockroachDB schema file whose one trigger fires
// when condition holds.
func cockroachTriggerFile(condition string) string {
	return "CREATE TABLE orders (id INT8 PRIMARY KEY);\n" +
		"CREATE FUNCTION touch() RETURNS TRIGGER LANGUAGE PLpgSQL AS $$ BEGIN RETURN NEW; END $$;\n" +
		"CREATE TRIGGER touch_orders BEFORE UPDATE ON orders FOR EACH ROW WHEN (" + condition + ") EXECUTE FUNCTION touch();\n"
}

// TestCockroachDBTriggerConditionE2E_SchemaDiffOfTwoFilesComparesTheCondition
// diffs two files whose trigger conditions differ, with a CockroachDB dev
// database, on both binaries, and natively for CockroachDB 25.4 named with
// --server-version. A 25.4 reader cannot report a trigger's condition, but
// neither side of this diff is a read: both files state their condition, so
// every run plans the trigger again (stokaro/ptah#7341).
//
// Continuous integration runs CockroachDB 26.4, where the dev server rows
// hold on the server itself and the --server-version row holds the 25.4
// capabilities. Pointed at a 25.4 server, every row is a 25.4 run. The plan's
// form follows the release line: 26.x replaces the trigger in place with
// CREATE OR REPLACE TRIGGER, 25.x drops it and creates it again, so the
// assertion accepts either and pins the new condition.
func TestCockroachDBTriggerConditionE2E_SchemaDiffOfTwoFilesComparesTheCondition(t *testing.T) {
	c := qt.New(t)
	dev := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.CockroachDB), "DROP DATABASE IF EXISTS %s CASCADE", renameInPath)
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "from.sql"), []byte(cockroachTriggerFile("(NEW).id > 0")), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "to.sql"), []byte(cockroachTriggerFile("(NEW).id > 1")), 0o600), qt.IsNil)

	runs := []clirun.Result{
		clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, "schema", "diff", "--from", "from.sql", "--to", "to.sql", "--dev-url", dev),
		clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
			"schema", "diff", "--from", "from.sql", "--to", "to.sql", "--dev-url", dev, "--server-version", "25.4"),
		clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir},
			"schema", "diff", "--from", "file://from.sql", "--to", "file://to.sql", "--dev-url", dev),
	}

	for _, run := range runs {
		c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
		c.Assert(run.Stdout, qt.Matches, `(?s).*(DROP TRIGGER.*touch_orders.*CREATE|CREATE OR REPLACE) TRIGGER.*touch_orders.*\(NEW\)\.id > 1.*`)
	}
}
