//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// cockroachTouchOrders creates a scratch database on the CockroachDB server
// engine names, holding the orders table, the touch function and, where
// trigger is set, the touch_orders trigger with a WHEN condition, and returns
// its URL.
func cockroachTouchOrders(c *qt.C, engine dbtarget.Engine, trigger bool) string {
	c.Helper()
	url := createdDevDialectDatabase(c, dbtarget.URL(c, engine), "DROP DATABASE IF EXISTS %s CASCADE", renameInPath)
	statements := []string{
		"CREATE TABLE orders (id INT PRIMARY KEY, touched TIMESTAMPTZ)",
		"CREATE FUNCTION touch() RETURNS TRIGGER LANGUAGE PLpgSQL AS $$ BEGIN NEW.touched := now(); RETURN NEW; END $$",
	}
	statements = append(statements, map[bool][]string{true: {
		"CREATE TRIGGER touch_orders BEFORE INSERT ON orders FOR EACH ROW WHEN ((NEW).id > 0) EXECUTE FUNCTION touch()",
	}}[trigger]...)
	conn := connectDevDialect(c, url)
	for _, statement := range statements {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	return url
}

// cockroach25Version answers the version the CockroachDB 25.4 server reports,
// so a test cannot pass against a server of a line that reports conditions.
func cockroach25Version(c *qt.C, url string) string {
	c.Helper()
	var version string
	c.Assert(connectDevDialect(c, url).QueryRowContext(c.Context(), "SELECT version()").Scan(&version), qt.IsNil)
	return version
}

// touchOrdersDefinitions answers the definition of every touch_orders trigger
// the database at url holds, as the server prints it.
func touchOrdersDefinitions(c *qt.C, url string) []string {
	c.Helper()
	rows, err := connectDevDialect(c, url).QueryContext(c.Context(),
		"SELECT pg_get_triggerdef(oid) FROM pg_trigger WHERE tgname = 'touch_orders'")
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var definitions []string
	for rows.Next() {
		var definition string
		c.Assert(rows.Scan(&definition), qt.IsNil)
		definitions = append(definitions, definition)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return definitions
}

// TestSchemaApplyFromACockroachDB25ReadKeepsTheTriggerCondition_HappyPath
// applies a CockroachDB 25.4 database, as the desired schema, to a database on
// a newer line holding the same trigger with its WHEN condition. 25.4 has no
// pg_get_triggerdef, so its read reports the trigger without the condition and
// marks it unread; the condition is not compared, the run plans nothing, and
// the trigger read back from the target still fires on its condition. Without
// the mark the plan replaces the trigger without WHEN (stokaro/ptah#7344).
func TestSchemaApplyFromACockroachDB25ReadKeepsTheTriggerCondition_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired := cockroachTouchOrders(c, dbtarget.CockroachDB25, true)
	c.Assert(cockroach25Version(c, desired), qt.Matches, `CockroachDB CCL v25\.4\..*`)
	target := cockroachTouchOrders(c, dbtarget.CockroachDB, true)

	run := clirun.Run(c, clirun.Ptah, clirun.Options{},
		"schema", "apply", "--db-url", target, "--to", desired, "--auto-approve")

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(touchOrdersDefinitions(c, target), qt.DeepEquals, []string{
		"CREATE TRIGGER touch_orders BEFORE INSERT ON public.orders FOR EACH ROW WHEN (new).id > 0:::INT8 EXECUTE FUNCTION public.touch()",
	})
}

// TestSchemaApplyFromACockroachDB25ReadKeepsTheTriggerCondition_FailurePath
// applies a CockroachDB 25.4 database holding the trigger to a database that
// lacks it. The plan would create the trigger without WHEN, so the run is
// refused, and the target is left without the trigger.
func TestSchemaApplyFromACockroachDB25ReadKeepsTheTriggerCondition_FailurePath(t *testing.T) {
	c := qt.New(t)
	desired := cockroachTouchOrders(c, dbtarget.CockroachDB25, true)
	c.Assert(cockroach25Version(c, desired), qt.Matches, `CockroachDB CCL v25\.4\..*`)
	target := cockroachTouchOrders(c, dbtarget.CockroachDB, false)

	run := clirun.Run(c, clirun.Ptah, clirun.Options{},
		"schema", "apply", "--db-url", target, "--to", desired, "--auto-approve")

	c.Assert(run.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", run.Stdout))
	c.Assert(run.Stderr, qt.Matches, `(?s).*cannot create trigger "touch_orders" on "public\.orders": `+
		`the database read it comes from could not report its WHEN condition.*`)
	c.Assert(touchOrdersDefinitions(c, target), qt.HasLen, 0)
}
