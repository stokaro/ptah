package schemaload_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemaload"
)

// The native surface reads each --schema-file on its own, so a `schema.`
// reference in one file is answered by the `schema` block of another
// (stokaro/ptah#7649).
func TestSchemaBlockNameAcrossSchemaFiles_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	table := filepath.Join(dir, "tables.hcl")
	schema := filepath.Join(dir, "schema.hcl")
	c.Assert(os.WriteFile(table, []byte(`table "users" {
  schema = schema.tenant
  column "id" { type = int }
}
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(schema, []byte(`variable "tenant" { type = string }
schema "tenant" { name = var.tenant }
`), 0o600), qt.IsNil)

	database, err := schemaload.Load(schemaload.Options{
		Owners:      builtintest.Runtime(),
		SchemaFiles: []string{table, schema},
		Dialect:     "postgres",
		Vars:        []string{"tenant=acme"},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(database.Tables, qt.HasLen, 1)
	c.Check(database.Tables[0].QualifiedName(), qt.Equals, "acme.users")
}
