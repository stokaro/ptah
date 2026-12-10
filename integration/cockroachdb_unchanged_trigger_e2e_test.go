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

// touchOrdersDocument states the database cockroachTouchOrders creates with
// its trigger, event being the event the trigger fires on.
func touchOrdersDocument(c *qt.C, event string) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), "doc.sql")
	c.Assert(os.WriteFile(path, []byte(
		"CREATE TABLE orders (id INT PRIMARY KEY, touched TIMESTAMPTZ);\n"+
			"CREATE FUNCTION touch() RETURNS TRIGGER LANGUAGE PLpgSQL AS $$ BEGIN NEW.touched := now(); RETURN NEW; END $$;\n"+
			"CREATE TRIGGER touch_orders BEFORE "+event+" ON orders FOR EACH ROW WHEN ((NEW).id > 0) EXECUTE FUNCTION touch();\n",
	), 0o600), qt.IsNil)
	return path
}

// TestSchemaDiffFromADocumentToTheCockroachDBTriggerItStates_HappyPath diffs a
// document to a CockroachDB database holding the trigger the document states,
// on 25.4, whose read carries no WHEN condition, and on the newest line. The
// read names the function the trigger runs and keeps its source, and the
// document names the function, so nothing is planned for the trigger, with a
// dev database and without one. Without the document's function the trigger
// is planned for replacement, which 25.4 refuses (stokaro/ptah#7354).
func TestSchemaDiffFromADocumentToTheCockroachDBTriggerItStates_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
		dev    bool
	}{
		{name: "CockroachDB 25.4", engine: dbtarget.CockroachDB25},
		{name: "CockroachDB 25.4 with a dev database", engine: dbtarget.CockroachDB25, dev: true},
		{name: "the newest CockroachDB", engine: dbtarget.CockroachDB},
		{name: "the newest CockroachDB with a dev database", engine: dbtarget.CockroachDB, dev: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := cockroachTouchOrders(c, test.engine, true)
			args := []string{"schema", "diff", "--from", touchOrdersDocument(c, "INSERT"), "--to", database}
			devArgs := map[bool][]string{true: {"--dev-url", createdDevDialectDatabase(c, dbtarget.URL(c, test.engine),
				"DROP DATABASE IF EXISTS %s CASCADE", renameInPath)}}[test.dev]

			run := clirun.Run(c, clirun.Ptah, clirun.Options{}, append(args, devArgs...)...)

			c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stdout, qt.Not(qt.Contains), "TRIGGER")
		})
	}
}

// TestSchemaDiffFromADocumentToTheCockroachDBTriggerItStates_FailurePath diffs
// a document whose trigger fires on another event to the CockroachDB 25.4
// database. The plan has to replace the trigger as the read states it, and the
// read could not report its WHEN condition, so the diff is refused.
func TestSchemaDiffFromADocumentToTheCockroachDBTriggerItStates_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := cockroachTouchOrders(c, dbtarget.CockroachDB25, true)

	run := clirun.Run(c, clirun.Ptah, clirun.Options{},
		"schema", "diff", "--from", touchOrdersDocument(c, "UPDATE"), "--to", database)

	c.Assert(run.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", run.Stdout))
	c.Assert(run.Stderr, qt.Matches, `(?s).*cannot replace trigger "touch_orders" on "public\.orders": `+
		`the database read it comes from could not report its WHEN condition.*`)
}
