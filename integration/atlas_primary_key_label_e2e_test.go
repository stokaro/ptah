//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// TestCompatSchemaApplyNamesAPrimaryKeyByItsLabelE2E applies an HCL document
// whose primary_key block carries the label items_pk to a PostgreSQL table
// whose key the server named items_pkey. The label is the key's name, so the
// plan renames the key, as the same key written `CONSTRAINT items_pk PRIMARY
// KEY` in SQL does, and the name read back from the catalog is the label.
// Without the label read the run reports the schema synced and the key keeps
// the server's name (stokaro/ptah#7351).
func TestCompatSchemaApplyNamesAPrimaryKeyByItsLabelE2E(t *testing.T) {
	c := qt.New(t)
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL),
		"DROP DATABASE IF EXISTS %s WITH (FORCE)", renameInPath)
	dev := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL),
		"DROP DATABASE IF EXISTS %s WITH (FORCE)", renameInPath)
	conn := connectDevDialect(c, target)
	_, err := conn.ExecContext(c.Context(), "CREATE TABLE items (id int PRIMARY KEY)")
	c.Assert(err, qt.IsNil)
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "schema.hcl"), []byte(`schema "public" {}
table "items" {
  schema = schema.public
  column "id" {
    type = int
    null = false
  }
  primary_key "items_pk" {
    columns = [column.id]
  }
}
`), 0o600), qt.IsNil)

	run := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir},
		"schema", "apply", "--url", target, "--to", "file://schema.hcl", "--dev-url", dev, "--auto-approve")

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stdout, qt.Contains, `RENAME CONSTRAINT "items_pkey" TO "items_pk"`)
	var name string
	c.Assert(conn.QueryRowContext(c.Context(),
		"SELECT conname FROM pg_constraint WHERE conrelid = 'items'::regclass AND contype = 'p'").Scan(&name), qt.IsNil)
	c.Assert(name, qt.Equals, "items_pk")
}
