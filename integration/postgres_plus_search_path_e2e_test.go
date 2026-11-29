//go:build integration

package integration_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestPlusSignSearchPathRoundTripE2E inspects a database through a URL whose
// search_path is `a+b`, written with a bare plus sign, and applies the document
// it printed back through the same URL. The driver sends the plus sign as
// itself, so the session selects the schema `a+b`, and the run is limited to
// that schema too. The database also holds the schema `a b`, which is the
// schema the value names when a plus sign is read as a space. Read that way,
// the apply refuses the inspected document: the URL is limited to schema
// "a b", and the document declares "a+b".
func TestPlusSignSearchPathRoundTripE2E(t *testing.T) {
	c := qt.New(t)
	database := newEmptyReadScopeDatabase(c, "plus_search_path")
	for _, statement := range []string{
		`CREATE SCHEMA "a+b"`, `CREATE SCHEMA "a b"`,
		`CREATE TABLE "a+b".t_plus (id integer)`, `CREATE TABLE "a b".t_space (id integer)`,
	} {
		execPostgresFamilySQL(c, c.Context(), database, statement)
	}
	target := withURLParameter(database, "search_path", "a+b")
	dir := c.TempDir()

	inspected := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "schema", "inspect", "-u", target)

	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Contains, "schema \"a+b\" {\n}")
	c.Assert(inspected.Stdout, qt.Contains, "table \"t_plus\" {\n  schema = schema[\"a+b\"]")
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "t_space")
	document := writeSpacedSchemaFile(c, "inspected.hcl", inspected.Stdout)

	applied := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir},
		"schema", "apply", "-u", target, "--to", "file://"+filepath.ToSlash(document), "--dry-run",
	)

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stdout, qt.Contains, "Schema is synced, no changes to be made")
}
