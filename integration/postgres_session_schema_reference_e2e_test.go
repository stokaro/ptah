//go:build integration

package integration_test

import (
	"net/url"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// postgresForeignKeyTargets lists each foreign key of the database url names
// with the schema and table it references, ordered by key name.
func postgresForeignKeyTargets(c *qt.C, rawURL string) string {
	c.Helper()
	var keys string
	c.Assert(connectDevDialect(c, rawURL).QueryRowContext(c.Context(),
		"SELECT string_agg(c.conname || ' -> ' || n.nspname || '.' || r.relname, ',' ORDER BY c.conname) "+
			"FROM pg_constraint c JOIN pg_class r ON r.oid = c.confrelid "+
			"JOIN pg_namespace n ON n.oid = r.relnamespace WHERE c.contype = 'f'",
	).Scan(&keys), qt.IsNil)
	return keys
}

// postgresSchemaFile writes text to a schema file of the test's own.
func postgresSchemaFile(c *qt.C, text string) string {
	c.Helper()
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(text), 0o600), qt.IsNil)
	return schema
}

// TestSchemaApplyReadsAPostgresKeyWithoutASchemaInTheSessionSchema_HappyPath
// applies a SQL file that declares u without a schema and s1.u, and from
// s1.t2 references u without a schema, on the column and as a table
// constraint, and as public.u. PostgreSQL reads a reference without a schema
// along the session's search path, so every key references public.u, as the
// file run with psql would create it, and the next plan finds nothing to do.
// Resolved in the referencing table's schema first, the table constraint's
// key references s1.u (stokaro/ptah#7459).
func TestSchemaApplyReadsAPostgresKeyWithoutASchemaInTheSessionSchema_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := postgresScratchDevURL(c, "ptah_bare_reference")
	document := postgresSchemaFile(c, "CREATE SCHEMA s1;\n"+
		"CREATE TABLE u (id int PRIMARY KEY);\n"+
		"CREATE TABLE s1.u (id int PRIMARY KEY);\n"+
		"CREATE TABLE s1.t2 (id int PRIMARY KEY, a int REFERENCES u (id), b int, c int,\n"+
		"  CONSTRAINT fk_b FOREIGN KEY (b) REFERENCES u (id), CONSTRAINT fk_c FOREIGN KEY (c) REFERENCES public.u (id));\n")

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database,
		"--schema-file", document, "--schemas", "public,s1", "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))

	c.Assert(postgresForeignKeyTargets(c, database), qt.Equals, "fk_b -> public.u,fk_c -> public.u,t2_a_fkey -> public.u")
	again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document,
		"--schemas", "public,s1")
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schemas are synced")
}

// TestSchemaApplyKeepsAPostgresKeyQualified_HappyPath applies, through a URL
// whose search_path is s2, a SQL file that declares u without a schema and
// references public.u, a table the database holds outside s2. The session
// creates u in s2, so the plan writes the reference with its schema and the
// key references public.u. Read against the descriptor's fixed default schema
// public, the reference is taken for the declared u and written without a
// schema, and the key references s2.u (stokaro/ptah#7457).
func TestSchemaApplyKeepsAPostgresKeyQualified_HappyPath(t *testing.T) {
	c := qt.New(t)
	admin := postgresScratchDevURL(c, "ptah_qualified_reference")
	for _, statement := range []string{"CREATE SCHEMA s2", "CREATE TABLE public.u (id int PRIMARY KEY)"} {
		_, err := connectDevDialect(c, admin).ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	parsed, err := url.Parse(admin)
	c.Assert(err, qt.IsNil)
	query := parsed.Query()
	query.Set("search_path", "s2")
	parsed.RawQuery = query.Encode()
	database := parsed.String()
	document := postgresSchemaFile(c, "CREATE TABLE u (id int PRIMARY KEY);\n"+
		"CREATE TABLE c (id int PRIMARY KEY, u_id int REFERENCES public.u (id));\n")

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database,
		"--schema-file", document, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))

	c.Assert(postgresForeignKeyTargets(c, admin), qt.Equals, "c_u_id_fkey -> public.u")
	again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document)
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schemas are synced")
}

// postgresBlockReferenceDocument declares owners and accounts in app, and
// users in app with a single-column key to owners and a two-column key to
// accounts, each naming its target by the block label alone.
const postgresBlockReferenceDocument = `
schema "app" {
}

table "owners" {
  schema = schema.app
  column "id" {
    type = bigint
  }
  primary_key {
    columns = [column.id]
  }
}

table "accounts" {
  schema = schema.app
  column "tenant_id" {
    type = bigint
  }
  column "id" {
    type = bigint
  }
  primary_key {
    columns = [column.tenant_id, column.id]
  }
}

table "users" {
  schema = schema.app
  column "id" {
    type = bigint
  }
  column "tenant_id" {
    type = bigint
  }
  column "account_id" {
    type = bigint
  }
  column "owner_id" {
    type = bigint
  }
  primary_key {
    columns = [column.id]
  }
  foreign_key "users_account_fk" {
    columns     = [column.tenant_id, column.account_id]
    ref_columns = [table.accounts.column.tenant_id, table.accounts.column.id]
  }
  foreign_key "users_owner_fk" {
    columns     = [column.owner_id]
    ref_columns = [table.owners.column.id]
  }
}
`

// TestSchemaApplyReadsAPostgresHCLKeyInTheBlocksSchema_HappyPath applies an
// HCL document whose keys from app.users name owners and accounts by the
// block label, as the pinned Atlas community binary writes a reference. The
// blocks are in app, so both keys reference the tables of app, and the next
// plan finds nothing to do. Written without a schema, PostgreSQL would read
// the names in public, where neither table is, and the plan is refused
// before it runs (stokaro/ptah#7459).
func TestSchemaApplyReadsAPostgresHCLKeyInTheBlocksSchema_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := postgresScratchDevURL(c, "ptah_block_reference")
	document := filepath.Join(c.TempDir(), "schema.hcl")
	c.Assert(os.WriteFile(document, []byte(postgresBlockReferenceDocument), 0o600), qt.IsNil)

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database,
		"--schema-file", document, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(postgresForeignKeyTargets(c, database), qt.Equals, "users_account_fk -> app.accounts,users_owner_fk -> app.owners")
	again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document)
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schemas are synced")
}
