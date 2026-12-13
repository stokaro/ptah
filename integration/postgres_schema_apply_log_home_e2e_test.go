//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyKeepsItsLogWhereTheFirstApplyPutItE2E applies two documents
// to a database that only schema apply writes, with CREATE SCHEMA postgres,
// the connecting role's name, between them. The default search_path is
// "$user", public, so from then on a table written without a schema
// resolves in postgres. The first apply keeps its log in public; the second
// writes both of its entries there too, and no postgres.ptah_schema_apply_log
// appears. Read along the search path, the second apply opens a new, empty
// log in postgres and the four entries split two and two.
func TestSchemaApplyKeepsItsLogWhereTheFirstApplyPutItE2E(t *testing.T) {
	c := qt.New(t)
	database := newEmptyReadScopeDatabase(c, "apply_log_home")
	dir := c.TempDir()
	first := filepath.Join(dir, "first.hcl")
	c.Assert(os.WriteFile(first, []byte(applyLogHomeFirstHCL), 0o600), qt.IsNil)
	second := filepath.Join(dir, "second.hcl")
	c.Assert(os.WriteFile(second, []byte(applyLogHomeSecondHCL), 0o600), qt.IsNil)
	applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
		"schema", "apply", "--db-url", database, "--schema-file", first, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	execPostgresFamilySQL(c, c.Context(), database, "CREATE SCHEMA postgres")

	applied = clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
		"schema", "apply", "--db-url", database, "--schema-file", second, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	var schemas string
	var entries int
	conn := connectDevDialect(c, database)
	c.Assert(conn.QueryRowContext(c.Context(), `
		SELECT string_agg(n.nspname, ',' ORDER BY n.nspname)
		FROM pg_catalog.pg_class t JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
		WHERE t.relname = 'ptah_schema_apply_log'`).Scan(&schemas), qt.IsNil)
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT count(*) FROM public.ptah_schema_apply_log").Scan(&entries), qt.IsNil)
	c.Assert(schemas, qt.Equals, "public")
	c.Assert(entries, qt.Equals, 4)
}

// The documents the test above applies: t1 in public, then t2 beside it,
// with the schema postgres declared so the second plan keeps it.
const (
	applyLogHomeFirstHCL = `schema "public" {}
table "t1" {
  schema = schema.public
  column "id" {
    type = integer
    null = true
  }
}
`
	applyLogHomeSecondHCL = `schema "public" {}
schema "postgres" {}
table "t1" {
  schema = schema.public
  column "id" {
    type = integer
    null = true
  }
}
table "t2" {
  schema = schema.public
  column "id" {
    type = integer
    null = true
  }
}
`
)
