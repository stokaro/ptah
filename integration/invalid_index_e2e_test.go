//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

const (
	invalidIndexTable    = "CREATE TABLE members (id bigint PRIMARY KEY, email text);\n"
	invalidIndexDeclared = invalidIndexTable + "CREATE UNIQUE INDEX idx_members_email ON members (email);\n"
	invalidIndexNamed    = "index public.members.idx_members_email is invalid"
)

// invalidIndexFixture is a database that holds the index a failed concurrent
// build left, with the duplicate that stopped it still in the table, and the
// schema file that declares the index.
func invalidIndexFixture(c *qt.C) (target, schema string) {
	c.Helper()
	target, _ = failedBuildAfterFirstRun(c)
	failedBuildExec(c, target, "DROP TABLE schema_migrations")
	schema = filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(invalidIndexDeclared), 0o600), qt.IsNil)
	return target, schema
}

// TestAnInvalidIndexIsADifferenceE2E compares a database whose unique index a
// failed build left invalid with the file that declares it. The definitions
// are equal and the server enforces nothing, so compare and drift report the
// index and exit as they do for any difference, and each says what is wrong
// with it.
func TestAnInvalidIndexIsADifferenceE2E(t *testing.T) {
	c := qt.New(t)
	target, schema := invalidIndexFixture(c)

	compared := runPtahIn(c, "schema", "compare", "--exit-code", "--db-url", target, "--schema-file", schema)
	drifted := runPtahIn(c, "schema", "drift", "--db-url", target, "--schema-file", schema)

	c.Assert(compared.ExitCode, qt.Equals, 1, historyComment(compared))
	c.Assert(compared.Stderr, qt.Contains, invalidIndexNamed)
	c.Assert(drifted.ExitCode, qt.Equals, 1, historyComment(drifted))
	c.Assert(drifted.Stderr, qt.Contains, invalidIndexNamed)
}

// TestSchemaApplyReplacesAnInvalidIndexE2E applies the file. The plan drops the
// invalid index and builds it again, the server refuses a duplicate from then
// on, and the next run is synced.
func TestSchemaApplyReplacesAnInvalidIndexE2E(t *testing.T) {
	c := qt.New(t)
	target, schema := invalidIndexFixture(c)

	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stderr, qt.Contains, invalidIndexNamed)
	c.Assert(readInt(c, target, failedBuildValid), qt.Equals, 1)
	again := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")
	c.Assert(again.Stdout, qt.Contains, "Schema is synced")
	c.Assert(again.Stderr, qt.Not(qt.Contains), "is invalid")
}

// TestSchemaInspectNamesAnInvalidIndexE2E inspects the database. The definition
// the output holds is the definition of a working index, so the read says
// beside it that this one is not.
func TestSchemaInspectNamesAnInvalidIndexE2E(t *testing.T) {
	c := qt.New(t)
	target, _ := invalidIndexFixture(c)

	inspected := runPtahIn(c, "schema", "inspect", "--db-url", target, "--format", "sql")

	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Contains, "idx_members_email")
	c.Assert(inspected.Stderr, qt.Contains, "idx_members_email is invalid")
}

// TestAPartitionedParentIndexIsNotAFailedBuildE2E creates the index of a
// partitioned table on the parent alone. The server keeps it invalid until
// every partition has its copy attached, and the comparison leaves it alone.
func TestAPartitionedParentIndexIsNotAFailedBuildE2E(t *testing.T) {
	c := qt.New(t)
	const table = "CREATE TABLE events (id bigint, kind text) PARTITION BY LIST (kind);\n" +
		"CREATE TABLE events_a PARTITION OF events FOR VALUES IN ('a');\n"
	target := databaseBuiltFrom(c, table+"CREATE INDEX events_id ON ONLY events (id);\n")
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(table+"CREATE INDEX events_id ON events (id);\n"), 0o600), qt.IsNil)

	planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")

	c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
	c.Assert(planned.Stdout, qt.Contains, "Schema is synced")
	c.Assert(planned.Stderr, qt.Not(qt.Contains), "is invalid")
}
