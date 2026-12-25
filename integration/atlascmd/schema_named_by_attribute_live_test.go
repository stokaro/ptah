//go:build integration

package atlas_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/dbschema"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/root"
	"ptah.run/internal/dbtarget"
)

// tenantSchema is one tenant's schema written once for every tenant: the
// `name` attribute says which schema the label stands for. Its new table
// references the one each target already holds, so a reference that keeps the
// label fails where the table's own schema does not.
const tenantSchema = `variable "tenant" {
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
  primary_key {
    columns = [column.id]
  }
}
table "posts" {
  schema = schema.tenant
  column "id" {
    type = int
  }
  column "user_id" {
    type = int
  }
  primary_key {
    columns = [column.id]
  }
  foreign_key "posts_user" {
    columns     = [column.user_id]
    ref_columns = [table.tenant.users.column.id]
  }
}
`

// TestSchemaApplyKeepsTheSchemaItsNameAttributeNames applies the tenant
// schema to a server that holds the tenant's table with rows. With the
// attribute left out of the reading, the objects belong to a schema called
// tenant, and the plan drops the real table. The rows say that it did not.
func TestSchemaApplyKeepsTheSchemaItsNameAttributeNames(t *testing.T) {
	c := qt.New(t)
	postgres := dbtarget.URL(c, dbtarget.PostgreSQL)
	seed := []string{"CREATE SCHEMA acme", "CREATE TABLE acme.users (id integer PRIMARY KEY)", "INSERT INTO acme.users VALUES (1), (2)"}
	scoped := "search_path=acme"

	tests := []struct {
		name string
		// command builds the command tree, and args its arguments.
		command func() *cobra.Command
		args    func(url, dev, schema string) []string
	}{
		{name: "schema apply of one schema of the database", command: compatCommand,
			args: func(url, dev, schema string) []string {
				return []string{"--url", url, "--to", "file://" + schema, "--schema", "acme", "--dev-url", dev}
			}},
		{name: "schema apply through a URL that names the schema", command: compatCommand,
			args: func(url, _, schema string) []string {
				return []string{"--url", withCleanGateQuery(url, scoped), "--to", "file://" + schema}
			}},
		{name: "the native schema apply", command: root.NewRootCommand,
			args: func(url, _, schema string) []string {
				return []string{"--db-url", withCleanGateQuery(url, scoped), "--schema-file", schema}
			}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			url := newCleanGateDatabase(c, postgres, seed)
			dev := newCleanGateDatabase(c, postgres, nil)
			schema := filepath.Join(c.TempDir(), "schema.hcl")
			c.Assert(os.WriteFile(schema, []byte(tenantSchema), 0o600), qt.IsNil)

			runNamedSchemaApply(c, test.command(), append(test.args(url, dev, schema), "--var", "tenant=acme")...)

			c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM acme.users"), qt.Equals, 2)
			c.Assert(namedSchemaCount(c, url, `SELECT count(*) FROM pg_constraint
WHERE conname = 'posts_user' AND conrelid = 'acme.posts'::regclass AND confrelid = 'acme.users'::regclass`), qt.Equals, 1)
			c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM pg_namespace WHERE nspname = 'tenant'"), qt.Equals, 0)
		})
	}
}

// splitTenantProject writes the tenant schema in two files, the tables in one
// and the schema block that names their schema in the other, and an atlas.hcl
// that names the files in each way a project can. The variable has a default,
// so a route that loses its value plans for another schema instead of refusing.
func splitTenantProject(c *qt.C, dir, url, dev string) {
	c.Helper()
	block, tables, found := strings.Cut(tenantSchema, "table \"users\"")
	c.Assert(found, qt.IsTrue)
	env := func(name, src string) string {
		return "env \"" + name + "\" {\n  src = " + src + "\n  url = \"" + url + "\"\n  dev = \"" + dev + "\"\n  schemas = [\"acme\"]\n}\n"
	}
	for name, text := range map[string]string{
		"a_tables.hcl": "table \"users\"" + tables,
		"b_schema.hcl": strings.Replace(block, "type = string", "type = string\n  default = \"other\"", 1),
		"atlas.hcl": `data "hcl_schema" "both" {
  paths = ["a_tables.hcl", "b_schema.hcl"]
  vars = {
    tenant = "acme"
  }
}
data "hcl_schema" "block" {
  path = "b_schema.hcl"
  vars = {
    tenant = "acme"
  }
}
data "composite_schema" "parts" {
  schema {
    url = "file://a_tables.hcl"
  }
  schema {
    url = data.hcl_schema.block.url
  }
}
` + env("both", "data.hcl_schema.both.url") + env("mixed", `["file://a_tables.hcl", data.hcl_schema.block.url]`) +
			env("composite", "data.composite_schema.parts.url"),
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600), qt.IsNil)
	}
}

// TestSchemaApplyKeepsTheSchemaAnotherFileNames applies the tenant schema
// split into two files through every route that takes several. Each file is
// parsed on its own, and a route that does not pass the names between them
// plans to drop the table that holds the rows.
func TestSchemaApplyKeepsTheSchemaAnotherFileNames(t *testing.T) {
	c := qt.New(t)
	postgres := dbtarget.URL(c, dbtarget.PostgreSQL)
	seed := []string{"CREATE SCHEMA acme", "CREATE TABLE acme.users (id integer PRIMARY KEY)", "INSERT INTO acme.users VALUES (1), (2)"}

	tests := []struct {
		name    string
		command func() *cobra.Command
		args    func(url, dev string) []string
	}{
		{name: "two files of schema apply", command: compatCommand,
			args: func(url, dev string) []string {
				return []string{"--url", url, "--dev-url", dev, "--schema", "acme", "--var", "tenant=acme",
					"--to", "file://a_tables.hcl", "--to", "file://b_schema.hcl"}
			}},
		{name: "two files of the native schema apply", command: root.NewRootCommand,
			args: func(url, _ string) []string {
				return []string{"--db-url", url, "--schemas", "acme", "--var", "tenant=acme",
					"--schema-file", "a_tables.hcl", "--schema-file", "b_schema.hcl"}
			}},
		{name: "the paths of one data source", command: compatCommand,
			args: func(_, _ string) []string { return []string{"--env", "both"} }},
		{name: "a file and a data source", command: compatCommand,
			args: func(_, _ string) []string { return []string{"--env", "mixed"} }},
		{name: "the parts of a composite schema", command: compatCommand,
			args: func(_, _ string) []string { return []string{"--env", "composite"} }},
		{name: "a data source of the native schema apply", command: root.NewRootCommand,
			args: func(url, _ string) []string {
				return []string{"--db-url", url, "--schemas", "acme", "--config", "atlas.hcl", "--env", "both", "--schema-file", "env://src"}
			}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			url := newCleanGateDatabase(c, postgres, seed)
			dev := newCleanGateDatabase(c, postgres, nil)
			dir := c.TempDir()
			splitTenantProject(c, dir, url, dev)
			// The native command reads the paths of a project from its own
			// directory.
			c.Chdir(dir)

			runNamedSchemaApply(c, test.command(), test.args(url, dev)...)

			c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM acme.users"), qt.Equals, 2)
			c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM pg_class WHERE oid = 'acme.posts'::regclass"), qt.Equals, 1)
			c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM pg_namespace WHERE nspname IN ('tenant', 'other')"), qt.Equals, 0)
		})
	}
}

// TestSchemaApplyKeepsTheDatabaseItsNameAttributeNamesMySQL is the same on an
// engine whose schema is a database of the server.
func TestSchemaApplyKeepsTheDatabaseItsNameAttributeNamesMySQL(t *testing.T) {
	c := qt.New(t)
	admin := dbtarget.URL(c, dbtarget.MySQLAdmin)
	url := createSkipMySQLDatabase(c, admin, "ptah7649_target")
	dev := createSkipMySQLDatabase(c, admin, "ptah7649_dev")
	namedSchemaExec(c, url, "CREATE TABLE users (id int NOT NULL PRIMARY KEY)")
	namedSchemaExec(c, url, "INSERT INTO users VALUES (1), (2)")
	schema := filepath.Join(c.TempDir(), "schema.hcl")
	c.Assert(os.WriteFile(schema, []byte(tenantSchema), 0o600), qt.IsNil)

	runNamedSchemaApply(c, compatCommand(), "--url", url, "--to", "file://"+schema,
		"--var", "tenant="+skipMySQLDatabaseName(c, url), "--dev-url", dev)

	c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM users"), qt.Equals, 2)
	c.Assert(namedSchemaCount(c, url, `SELECT count(*) FROM information_schema.referential_constraints
WHERE constraint_schema = DATABASE() AND unique_constraint_schema = DATABASE() AND constraint_name = 'posts_user'`), qt.Equals, 1)
}

// compatCommand is the compatibility command tree.
func compatCommand() *cobra.Command { return atlas.NewCompatCommand("atlas") }

// runNamedSchemaApply runs `schema apply` of command without a prompt and
// requires it to succeed.
func runNamedSchemaApply(c *qt.C, command *cobra.Command, args ...string) {
	c.Helper()
	var output bytes.Buffer
	command.SetOut(&output)
	command.SetErr(&output)
	command.SetArgs(append([]string{"schema", "apply", "--auto-approve"}, args...))
	c.Assert(command.ExecuteContext(c.Context()), qt.IsNil, qt.Commentf("%s", output.String()))
}

// namedSchemaCount reads one number from the database url names.
func namedSchemaCount(c *qt.C, url, query string) int {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(context.Background(), url)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	var count int
	c.Assert(conn.QueryRowContext(c.Context(), query).Scan(&count), qt.IsNil)
	return count
}

// namedSchemaExec runs one statement on the database url names.
func namedSchemaExec(c *qt.C, url, statement string) {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(context.Background(), url)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	_, err = conn.ExecContext(c.Context(), statement)
	c.Assert(err, qt.IsNil)
}
