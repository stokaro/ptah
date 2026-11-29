//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSchemaDiffBetweenTwoSchemaScopesE2E diffs two schemas of one database,
// each read through a URL whose search_path selects it, runs the statements
// on the --from schema, and diffs again: the second diff is synced. Each side
// is read unqualified, so the diff compares what the two schemas hold, and the
// --to schema's own name is not an object to add. Measured on master, the
// first diff opens with `CREATE SCHEMA IF NOT EXISTS "b";`, which the
// community binary does not write (stokaro/ptah#6565).
func TestSchemaDiffBetweenTwoSchemaScopesE2E(t *testing.T) {
	const want = "CREATE TABLE \"u\" (\n  \"id\" bigint PRIMARY KEY NOT NULL\n);\nALTER TABLE \"t\" ADD COLUMN \"x\" bigint;\n"
	for _, engine := range replayCleanupEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := declaredSchemaTarget(c, engine.engine)
			declaredSchemaExec(c, target, `CREATE SCHEMA a; CREATE SCHEMA b;
CREATE TABLE a.t (id int8 PRIMARY KEY);
CREATE TABLE b.t (id int8 PRIMARY KEY, x int8);
CREATE TABLE b.u (id int8 PRIMARY KEY);`)
			from, to := planE2ESearchPath(c, target, "a"), planE2ESearchPath(c, target, "b")

			diffed := runPtahIn(c, "schema", "diff", "--from", from, "--to", to)

			c.Assert(diffed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", diffed.Stdout, diffed.Stderr))
			c.Assert(diffed.Stdout, qt.Equals, want)
			declaredSchemaExec(c, from, diffed.Stdout)
			c.Assert(declaredSchemaHolds(c, target, "b"), qt.IsTrue)
			settled := runPtahIn(c, "schema", "diff", "--from", from, "--to", to)
			c.Assert(settled.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", settled.Stdout, settled.Stderr))
			c.Assert(settled.Stdout, qt.Equals, "Schemas are synced, no changes to be made.\n")
		})
	}
}
