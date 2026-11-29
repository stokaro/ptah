//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// A database whose name carries a non-ASCII letter makes the comparison ask
// the server which index names collide, and every table with a primary key
// brings the name PRIMARY. The server refuses PRIMARY as a key name with
// Error 1280, so the probe leaves it out. The apply adds a table beside the
// one the server holds, the test reads both back, and the next plan finds
// nothing to change.
func TestSchemaApplyMySQLFamilyNonASCIIDatabasePrimaryKeyE2E(t *testing.T) {
	const desired = "CREATE TABLE t (id INT PRIMARY KEY);\nCREATE TABLE u (id INT PRIMARY KEY);\n"
	for _, engine := range mysqlServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.admin)
			database, url := scratch.builtAs(c, "nx_é", "CREATE TABLE t (id INT PRIMARY KEY);\n")

			applied := applySchemaFile(c, url, desired, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(relationKind(c, scratch, database, "t"), qt.Equals, "BASE TABLE")
			c.Assert(relationKind(c, scratch, database, "u"), qt.Equals, "BASE TABLE")
			again := applySchemaFile(c, url, desired, "--dry-run")
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}
