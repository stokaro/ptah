package atlas_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
)

// runSchemaHCL declares a table, a key to it and an index in the schema a
// test names.
const runSchemaHCL = `schema "SCHEMA" {}
table "users" {
  schema = schema.SCHEMA
  column "id" { type = int }
  primary_key { columns = [column.id] }
}
table "pets" {
  schema = schema.SCHEMA
  column "owner" { type = int }
  foreign_key "fk_owner" {
    columns     = [column.owner]
    ref_columns = [table.users.column.id]
  }
  index "pets_owner" { columns = [column.owner] }
}
`

// qualifiedNamePattern matches a name written with a schema.
var qualifiedNamePattern = regexp.MustCompile(`"(main|app)"\.`)

// writeRunSchemaFixture writes the document for schema and an empty one beside
// it, and returns their paths.
func writeRunSchemaFixture(c *qt.C, schema string) (document, empty string) {
	c.Helper()
	dir := c.TempDir()
	document = filepath.Join(dir, "schema.hcl")
	empty = filepath.Join(dir, "empty.hcl")
	c.Assert(os.WriteFile(document, []byte(strings.ReplaceAll(runSchemaHCL, "SCHEMA", schema)), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(empty, nil, 0o600), qt.IsNil)
	return document, empty
}

// TestMigrateDiffWritesTheRunSchemaWithoutItsName is the regression test for
// stokaro/ptah#8411: on a dev URL limited to one schema, an HCL source was
// planned with its schema name in every statement, so a migration applied to
// another schema changed the one named instead.
func TestMigrateDiffWritesTheRunSchemaWithoutItsName(t *testing.T) {
	tests := []struct {
		name   string
		schema string
	}{
		{name: "the engine's namespace", schema: "main"},
		{name: "a schema named otherwise", schema: "app"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			document, _ := writeRunSchemaFixture(c, test.schema)
			migrations := filepath.Join(t.TempDir(), "migrations")

			_, stderr, err := runMigrateDiffExclude(atlascompatpolicy.Full(), "migrate", "diff", "init",
				"--dir", "file://"+migrations, "--to", "file://"+document, "--dev-url", "sqlite://dev?mode=memory")

			c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
			c.Check(generatedTables(c, migrations), qt.DeepEquals, []string{"pets", "users"})
			c.Check(generatedNames(c, migrations, qualifiedNamePattern), qt.HasLen, 0)
		})
	}
}

// TestSchemaDiffWritesTheRunSchemaWithoutItsName is the `schema diff` half:
// the two documents are compared on the dev database and the plan names no
// schema.
func TestSchemaDiffWritesTheRunSchemaWithoutItsName(t *testing.T) {
	c := qt.New(t)
	document, empty := writeRunSchemaFixture(c, "app")

	stdout, stderr, err := runMigrateDiffExclude(atlascompatpolicy.Full(), "schema", "diff",
		"--from", "file://"+empty, "--to", "file://"+document, "--dev-url", "sqlite://dev?mode=memory")

	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	c.Check(stdout, qt.Contains, `CREATE TABLE "users"`)
	c.Check(stdout, qt.Contains, `REFERENCES "users" ("id")`)
	c.Check(stdout, qt.Not(qt.Contains), `"app"`)
}
