//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// yugabyteBuildAfterFirstRun leaves a YugabyteDB database as a failed unique
// build does, with the duplicate that stopped it gone.
func yugabyteBuildAfterFirstRun(c *qt.C, up string) (target, dir string) {
	c.Helper()
	target = newYugabyteIndexDatabase(c, c.Context())
	execPostgresFamilySQL(c, c.Context(), target, failedBuildSeed)
	dir = failedBuildDir(c, up)
	first := failedBuildUpRun(c, target, dir)
	c.Assert(first.ExitCode, qt.Equals, 2, historyComment(first))
	c.Assert(first.Stderr, qt.Contains, `duplicate key value violates unique constraint "idx_members_email"`)
	failedBuildExec(c, target, "DELETE FROM members WHERE id = 2")
	c.Assert(readInt(c, target, failedBuildValid), qt.Equals, 0)
	return target, dir
}

// TestYugabyteDBAFailedBuildIsNotRecordedE2E runs a migration whose unique
// build failed a second time, and then repairs it. YugabyteDB keeps the index
// the failed build left and accepts duplicates past it, so neither run may
// record the migration, and both name the index and the one remedy the server
// has. After the drop the migration runs, and the server refuses a duplicate.
//
// A plain CREATE INDEX outside a transaction builds concurrently there, and
// leaves the same index behind.
func TestYugabyteDBAFailedBuildIsNotRecordedE2E(t *testing.T) {
	const named = `YugabyteDB reports index "public"."idx_members_email" (indisvalid=false, indisready=true) unusable`
	for _, test := range []struct{ name, up string }{
		{name: "IF NOT EXISTS", up: "-- +ptah no_transaction\nCREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_members_email ON members (email);\n"},
		{name: "the build a generated migration writes", up: failedBuildUp},
		{name: "a plain build", up: "-- +ptah no_transaction\nCREATE UNIQUE INDEX idx_members_email ON members (email);\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target, dir := yugabyteBuildAfterFirstRun(c, test.up)

			rerun := failedBuildUpRun(c, target, dir, "--allow-dirty")
			repair := runPtahIn(c, "migrations", "repair", "--version", "1", "--force", "--db-url", target, "--migrations-dir", dir)

			for _, refused := range []clirun.Result{rerun, repair} {
				c.Assert(refused.ExitCode, qt.Equals, 2, historyComment(refused))
				c.Assert(refused.Stderr, qt.Contains, named)
				c.Assert(refused.Stderr, qt.Contains, "drop the index")
				c.Assert(refused.Stderr, qt.Not(qt.Contains), "REINDEX")
			}
			failedBuildExec(c, target, `DROP INDEX "public"."idx_members_email"`)
			finished := failedBuildUpRun(c, target, dir, "--allow-dirty")
			c.Assert(finished.ExitCode, qt.Equals, 0, historyComment(finished))
			c.Assert(readInt(c, target, failedBuildValid), qt.Equals, 1)
		})
	}
}

// TestYugabyteDBAnExistingIndexStillAppliesE2E is the control: a migration
// whose IF NOT EXISTS finds a usable index of the name runs and is recorded.
func TestYugabyteDBAnExistingIndexStillAppliesE2E(t *testing.T) {
	c := qt.New(t)
	target := newYugabyteIndexDatabase(c, c.Context())
	execPostgresFamilySQL(c, c.Context(), target, "CREATE TABLE members (id bigint PRIMARY KEY, email text);\n"+
		"CREATE UNIQUE INDEX idx_members_email ON members (email);\n")

	run := failedBuildUpRun(c, target, failedBuildDir(c,
		"-- +ptah no_transaction\nCREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_members_email ON members (email);\n"))

	c.Assert(run.ExitCode, qt.Equals, 0, historyComment(run))
}

// TestYugabyteDBSchemaApplyReplacesAnInvalidIndexE2E applies the declaration
// of the index over the one a failed build left: the plan drops it and builds
// it again, and the next run is synced.
func TestYugabyteDBSchemaApplyReplacesAnInvalidIndexE2E(t *testing.T) {
	c := qt.New(t)
	target, _ := yugabyteBuildAfterFirstRun(c, failedBuildUp)
	failedBuildExec(c, target, "DROP TABLE schema_migrations")
	schema := writeYugabyteIndexSchema(c, "schema.sql", "CREATE TABLE members (id bigint PRIMARY KEY, email text);\n"+
		"CREATE UNIQUE INDEX idx_members_email ON members (email);\n")

	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stderr, qt.Contains, "index public.members.idx_members_email is invalid")
	c.Assert(readInt(c, target, failedBuildValid), qt.Equals, 1)
	again := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")
	c.Assert(again.Stdout, qt.Contains, "Schema is synced")
}
