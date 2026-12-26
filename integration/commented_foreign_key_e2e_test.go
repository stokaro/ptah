//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

const (
	commentedKeySQL = "CREATE TABLE p (a int, b int, PRIMARY KEY (a, b));\n" +
		"CREATE TABLE q (a int, b int,\n" +
		"  CONSTRAINT q_fk FOREIGN KEY (a, b) REFERENCES p (a, b) DEFERRABLE INITIALLY DEFERRED);\n" +
		"COMMENT ON CONSTRAINT q_fk ON q IS 'why';\n"
	commentedKeyRead = "SELECT condeferrable || ' ' || condeferred || ' ' || obj_description(oid, 'pg_constraint') " +
		"FROM pg_constraint WHERE conname = 'q_fk'"
)

// TestInspectedHCLKeepsTheDeferralOfACommentedKeyE2E inspects a database whose
// multi-column foreign key is deferred and has a comment, applies the document
// to that database, which plans nothing, and to an empty one, whose key then
// waits for the end of the transaction as the first one does.
func TestInspectedHCLKeepsTheDeferralOfACommentedKeyE2E(t *testing.T) {
	c := qt.New(t)
	source := databaseBuiltFrom(c, commentedKeySQL)
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", source)
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	schema := filepath.Join(c.TempDir(), "schema.hcl")
	c.Assert(os.WriteFile(schema, []byte(inspected.Stdout), 0o600), qt.IsNil)
	copied, _ := scratchReplayDatabase(c)
	dev, _ := scratchReplayDatabase(c)

	again := runPtahIn(c, "schema", "apply", "--db-url", source, "--schema-file", schema, "--dry-run")
	applied := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()}, "schema", "apply", "--url", copied,
		"--to", "file://"+filepath.ToSlash(schema), "--dev-url", dev, "--auto-approve")

	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(includeChildFixture{database: copied}.read(c, commentedKeyRead), qt.Equals, "true true why")
	execPostgresFamilySQL(c, c.Context(), copied, "BEGIN; INSERT INTO q VALUES (1, 2); INSERT INTO p VALUES (1, 2); COMMIT;")
}
