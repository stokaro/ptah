//go:build integration

package integration_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

// A grant on a database whose name differs from the run's database only by an
// accent, as ptáh_... differs from ptah_..., is not a grant on the run's
// database, and a declared revoke on a table there finds nothing to take
// (stokaro/ptah#6634). The server reaches neither database through the other
// on any lower_case_table_names, while the privilege views compare names under
// utf8mb3_general_ci, which ignores accents. Measured with the views deciding
// on a server that folds names: the read holds SELECT on the run's database,
// and the apply is refused with `holds SELECT ON <database>.*`, advising a
// revoke the server answers with Error 1141.
func TestSchemaApplyMySQLFamilyAccentTwinGrantE2E(t *testing.T) {
	const declared = "CREATE TABLE t1 (id INT PRIMARY KEY);\nREVOKE SELECT ON t1 FROM %[1]s;\n"
	for _, server := range slices.Concat(foldedScopeServers, exactScopeServers) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			run := newColumnGrantRunFrom(c, server.server, "CREATE TABLE t1 (id INT PRIMARY KEY);\n", nil)
			twin := strings.Replace(run.database, "ptah_", "ptáh_", 1)
			createMySQLDatabase(c, c.Context(), run.scratch.admin, twin)
			c.Cleanup(func() { dropMySQLDatabase(c, context.Background(), run.scratch.admin, twin) })
			grantOnPattern(c, run, twin)

			applied := run.apply(c, declared, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			again := run.apply(c, declared, "--dry-run")
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
			c.Assert(showGrants(c, run), qt.Contains, "GRANT SELECT ON `"+twin+"`.* TO `"+run.role+"`")
			c.Assert(run.privileges(c), qt.IsNil)
		})
	}
}
