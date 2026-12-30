package schema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/internal/exitcode"
)

func TestSchemaLintWholePolicy(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	path := writeSchemaSQLFile(c, dir, "schema.sql", "CREATE TABLE users (id INTEGER);")
	config := writeSchemaSQLFile(c, dir, "lint.yaml", `naming:
  match: "^t_"
  severity: error
rules:
  design/pk:
    match: "table.primary_key == null"
    message: needs a primary key
  design/custom:
    match: 'strcontains(statement.canonical, "CREATE TABLE")'
    message: a new table
`)
	out, err := runSchema("", "lint", "--schema-file", path, "--dialect", "sqlite", "--lint-config", config)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "users: needs a primary key")
	c.Assert(out, qt.Contains, `table name "users"`)
	c.Assert(out, qt.Contains, "a new table")
}
