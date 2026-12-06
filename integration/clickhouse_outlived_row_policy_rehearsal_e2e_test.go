//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// outlivedRehearsalSchema is a desired schema of the table other and no
// policy.
const outlivedRehearsalSchema = "CREATE TABLE other (id UInt64) ENGINE = MergeTree ORDER BY id;\n"

// outlivedRehearsalTables lists the tables of the connection's database,
// leaving out Ptah's own bookkeeping.
const outlivedRehearsalTables = "SELECT arrayStringConcat(groupArray(name), ',') FROM " +
	"(SELECT name FROM system.tables WHERE database = currentDatabase() AND NOT startsWith(name, 'ptah_') ORDER BY name)"

// TestClickHouseOutlivedRowPolicyRehearsal_HappyPath follows the remedy the
// rehearsal of a plan that drops an outlived policy names (see
// TestClickHouseOutlivedRowPolicy_RehearsalRefusesTheDrop): once leak is
// dropped outside the plan, the plan holds no policy statement, and the
// rehearsed apply creates other. The control beside it rehearses a drop the
// dev database can answer: a policy on a table the target holds, which the
// baseline writes, so with the SQL trusted the plan that drops it rehearses
// and applies.
func TestClickHouseOutlivedRowPolicyRehearsal_HappyPath(t *testing.T) {
	for _, server := range clickHouseServers(qt.New(t)) {
		t.Run(server.name+"/the policy dropped outside the plan", func(t *testing.T) {
			c := qt.New(t)
			target, conn := outlivedScratch(c, server.url, "USING 1 TO ALL")
			dev, _ := outlivedDatabase(c, server.url)
			dir := writeOutlivedRehearsalSchema(c)
			rebuildExec(c, conn, "DROP ROW POLICY leak ON t")

			got := outlivedRunWith(c, dir, nil, "schema", "apply", "--db-url", target,
				"--schema-file", "schema.sql", "--dev-url", dev, "--auto-approve")

			c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
			c.Assert(got.Stdout, qt.Not(qt.Contains), "ROW POLICY")
			c.Assert(outlivedPolicies(c, conn), qt.IsNil)
			c.Assert(heldColumns(c, target, outlivedRehearsalTables), qt.Equals, "other")
		})
		t.Run(server.name+"/a policy on a held table, trusted", func(t *testing.T) {
			c := qt.New(t)
			target, conn := outlivedDatabase(c, server.url, "held ON other")
			dev, _ := outlivedDatabase(c, server.url, "held ON other")
			dir := writeOutlivedRehearsalSchema(c)
			rebuildExec(c, conn,
				"CREATE TABLE other (id UInt64) ENGINE = MergeTree ORDER BY id",
				"CREATE ROW POLICY held ON other USING 1 TO ALL",
			)

			got := outlivedRunWith(c, dir, []string{"PTAH_TRUST_REPLAY_SQL=1"}, "schema", "apply", "--db-url", target,
				"--schema-file", "schema.sql", "--dev-url", dev, "--auto-approve")

			c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
			c.Assert(got.Stdout, qt.Contains, "DROP ROW POLICY `held` ON `other`;")
			c.Assert(outlivedPolicies(c, conn), qt.IsNil)
		})
	}
}

// writeOutlivedRehearsalSchema writes outlivedRehearsalSchema to schema.sql in
// a directory and returns the directory.
func writeOutlivedRehearsalSchema(c *qt.C) string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "schema.sql"), []byte(outlivedRehearsalSchema), 0o600), qt.IsNil) // #nosec G703 -- the path is c.TempDir() plus a constant name
	return dir
}
