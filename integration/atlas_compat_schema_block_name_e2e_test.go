//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/internal/dbtarget"
)

// atlasSchemaBlockNameHCL is the shape Atlas documents for running one file
// against several tenants: the label is the handle, `name` the schema.
const atlasSchemaBlockNameHCL = `variable "tenant" {
  type = string
}
schema "tenant" {
  name = var.tenant
}
table "users" {
  schema = schema.tenant
  column "id" {
    type = int
  }
}
`

// TestAtlasCompatSchemaBlockNameKeepsTheTenantTablesE2E is the regression test
// for stokaro/ptah#7649: the `name` of a schema block was dropped, the label
// taken for the schema, and `--schema` then planned DROP TABLE for the tables
// of a tenant the file describes.
func TestAtlasCompatSchemaBlockNameKeepsTheTenantTablesE2E(t *testing.T) {
	c := qt.New(t)
	adminURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	target, db := newSchemaBlockNameDatabase(c, ctx, adminURL, "target")
	dev, devDB := newSchemaBlockNameDatabase(c, ctx, adminURL, "dev")
	for _, statement := range []string{
		"CREATE SCHEMA acme",
		"CREATE TABLE acme.users (id int NOT NULL)",
		"INSERT INTO acme.users VALUES (1)",
	} {
		_, err := db.ExecContext(ctx, statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	_, err := devDB.ExecContext(ctx, "SELECT 1")
	c.Assert(err, qt.IsNil)
	file := writeSchemaBlockNameFile(c)

	output, err := runCompatVerb("schema", "apply", "--url", target, "--schema", "acme",
		"--to", "file://"+file, "--var", "tenant=acme", "--dev-url", dev, "--auto-approve")

	c.Assert(err, qt.IsNil, qt.Commentf("%s", output))
	c.Assert(output, qt.Contains, "Schema is synced, no changes to be made")
	var rows int
	c.Assert(db.QueryRowContext(ctx, "SELECT count(*) FROM acme.users").Scan(&rows), qt.IsNil)
	c.Assert(rows, qt.Equals, 1)
}

// TestAtlasCompatSchemaBlockNameAppliesToTheNamedSchemaE2E applies the same
// document to an empty database, where the schema is the variable's value.
func TestAtlasCompatSchemaBlockNameAppliesToTheNamedSchemaE2E(t *testing.T) {
	c := qt.New(t)
	adminURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	target, db := newSchemaBlockNameDatabase(c, ctx, adminURL, "vars")
	file := writeSchemaBlockNameFile(c)

	output, err := runCompatVerb("schema", "apply", "--url", target,
		"--to", "file://"+file, "--var", "tenant=public", "--auto-approve")

	c.Assert(err, qt.IsNil, qt.Commentf("%s", output))
	var table, tenantSchema bool
	c.Assert(db.QueryRowContext(ctx, `SELECT
		to_regclass('public.users') IS NOT NULL,
		EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'tenant')`).Scan(&table, &tenantSchema), qt.IsNil)
	c.Check(table, qt.IsTrue)
	c.Check(tenantSchema, qt.IsFalse)
}

// newSchemaBlockNameDatabase creates a throwaway database and returns its URL
// and a connection to it.
func newSchemaBlockNameDatabase(c *qt.C, ctx context.Context, adminURL, role string) (string, *sql.DB) {
	c.Helper()

	adminDB, err := sql.Open("pgx", adminURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = adminDB.Close() })

	name := fmt.Sprintf("ptah_schema_name_%s_%d", role, time.Now().UnixNano())
	createE2EDatabase(c, ctx, adminDB, name)
	c.Cleanup(func() { dropE2EDatabase(c, context.Background(), adminDB, name) })

	databaseURL := replaceDatabaseName(c, adminURL, name)
	db, err := sql.Open("pgx", databaseURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = db.Close() })
	return databaseURL, db
}

func writeSchemaBlockNameFile(c *qt.C) string {
	c.Helper()

	path := filepath.Join(c.TempDir(), "tenant.hcl")
	c.Assert(os.WriteFile(path, []byte(atlasSchemaBlockNameHCL), 0o600), qt.IsNil)
	return path
}
