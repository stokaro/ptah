//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSQLiteTriggerMovedToAnotherTableE2E applies a schema with a trigger g on
// t, then the schema with g on u, and reads sqlite_schema back. SQLite keeps
// one trigger namespace per schema: measured on sqlite3 3.54.0, CREATE
// TRIGGER g ... ON u while g is on t answers `trigger g already exists`, so a
// plan that creates the new trigger before it drops the old one fails on every
// apply (stokaro/ptah#7183).
func TestSQLiteTriggerMovedToAnotherTableE2E(t *testing.T) {
	c := qt.New(t)
	target := sqliteScratchURL(c)
	tables := "CREATE TABLE t (a INTEGER);\nCREATE TABLE u (a INTEGER);\n"
	before := writeTriggerNamespaceSchema(c, tables+"CREATE TRIGGER g AFTER INSERT ON t BEGIN SELECT 1; END;\n")
	after := writeTriggerNamespaceSchema(c, tables+"CREATE TRIGGER g AFTER INSERT ON u BEGIN SELECT 1; END;\n")

	first := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", before, "--auto-approve")
	moved := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", after, "--auto-approve")
	again := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", after, "--auto-approve")

	c.Assert(first.ExitCode, qt.Equals, 0, historyComment(first))
	c.Assert(moved.ExitCode, qt.Equals, 0, historyComment(moved))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
	c.Assert(catalogReadBack(c, target, []string{
		"SELECT name || '|' || tbl_name FROM sqlite_schema WHERE type = 'trigger'",
	}), qt.DeepEquals, [][]string{{"g|u"}})
}
