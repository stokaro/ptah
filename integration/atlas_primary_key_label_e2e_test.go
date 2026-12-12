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

// TestCompatSchemaApplyRefusesAClickHousePrimaryKeyLabelE2E applies an HCL
// document whose primary_key block carries a label to an empty ClickHouse
// database. A ClickHouse primary key is a clause of the table and has no name,
// so the label cannot be kept: the run refuses it before planning and creates
// nothing. Without the refusal the table is created and the name is lost
// without a word.
func TestCompatSchemaApplyRefusesAClickHousePrimaryKeyLabelE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC",
				renameInPath)
			dev := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC",
				renameInPath)
			database := databaseNameOf(c, target)
			dir := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "schema.hcl"), []byte(`schema "`+database+`" {}
table "items" {
  schema = schema.`+database+`
  column "id" {
    type = bigint
    null = false
  }
  primary_key "items_pk" {
    columns = [column.id]
  }
}
`), 0o600), qt.IsNil)

			run := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir},
				"schema", "apply", "--url", target, "--to", "file://schema.hcl", "--dev-url", dev, "--auto-approve")

			c.Assert(run.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stderr, qt.Contains, `primary_key label "items_pk": clickhouse keeps no name for a primary key, `+
				`which is a clause of the table, so the key cannot carry the name; remove the label`)
			c.Assert(catalogReadBack(c, target, []string{
				"SELECT toString(count()) FROM system.tables WHERE database = currentDatabase()",
			}), qt.DeepEquals, [][]string{{"0"}})
		})
	}
}
