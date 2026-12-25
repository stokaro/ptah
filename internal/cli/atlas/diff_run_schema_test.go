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

// writeRunSchemaMixedFixture writes a schema "app" users table as HCL, and SQL
// files beside it: one naming app.users and two naming their tables bare.
func writeRunSchemaMixedFixture(c *qt.C) string {
	c.Helper()
	dir := c.TempDir()
	write := func(name, content string) {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
	}
	write("users.hcl", `schema "app" {}
table "users" {
  schema = schema.app
  column "id" { type = int }
  primary_key { columns = [column.id] }
}
`)
	write("qualified_users.sql", "CREATE TABLE app.users (id int NOT NULL, PRIMARY KEY (id));\n")
	write("qualified_pets.sql", "CREATE TABLE app.pets (owner int NOT NULL,\n"+
		"  CONSTRAINT fk_owner FOREIGN KEY (owner) REFERENCES app.users (id));\n")
	write("bare_pets.sql", "CREATE TABLE pets (owner int NOT NULL,\n"+
		"  CONSTRAINT fk_owner FOREIGN KEY (owner) REFERENCES users (id));\n")
	write("empty.hcl", "")
	return dir
}

// TestSchemaDiffPairsAQualifiedSQLFileWithHCL compares the same table written
// as HCL and as SQL that names its schema, in both directions. Reading the HCL
// one without the schema planned a move of the table.
func TestSchemaDiffPairsAQualifiedSQLFileWithHCL(t *testing.T) {
	tests := []struct {
		name     string
		from, to string
	}{
		{name: "SQL to HCL", from: "qualified_users.sql", to: "users.hcl"},
		{name: "HCL to SQL", from: "users.hcl", to: "qualified_users.sql"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := writeRunSchemaMixedFixture(c)

			stdout, stderr, err := runMigrateDiffExclude(atlascompatpolicy.Full(), "schema", "diff",
				"--from", "file://"+filepath.Join(dir, test.from), "--to", "file://"+filepath.Join(dir, test.to),
				"--dev-url", "sqlite://dev?mode=memory")

			c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
			c.Assert(stdout, qt.Contains, "Schemas are synced")
		})
	}
}

// TestSchemaDiffNamesAMixedDesiredStateOneWay reads HCL and SQL files as one
// desired state: the key of the SQL table has to reach the HCL one, so both are
// named with the schema where the SQL writes it, and without it otherwise.
func TestSchemaDiffNamesAMixedDesiredStateOneWay(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{name: "the SQL file writes the schema", sql: "qualified_pets.sql", want: `REFERENCES "app"."users" ("id")`},
		{name: "the SQL file writes bare names", sql: "bare_pets.sql", want: `REFERENCES "users" ("id")`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := writeRunSchemaMixedFixture(c)

			stdout, stderr, err := runMigrateDiffExclude(atlascompatpolicy.Full(), "schema", "diff",
				"--from", "file://"+filepath.Join(dir, "empty.hcl"),
				"--to", "file://"+filepath.Join(dir, "users.hcl"), "--to", "file://"+filepath.Join(dir, test.sql),
				"--dev-url", "sqlite://dev?mode=memory")

			c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
			c.Assert(stdout, qt.Contains, test.want)
		})
	}
}

// TestSchemaDiffSelectorsReachTheWrittenSchema selects against a document whose
// schema the run would read as SQLite's main. A selector that qualifies with
// the written name keeps the document's names, so it goes on selecting; read
// under the run's name it matched nothing, and `--exclude app.pets` planned
// pets (stokaro/ptah#8411). A selector that names no schema, or every one, does
// not need the name, and the plan is written without it.
func TestSchemaDiffSelectorsReachTheWrittenSchema(t *testing.T) {
	tests := []struct {
		name     string
		selector []string
		want     string
	}{
		{name: "exclude by the written name", selector: []string{"--exclude", "app.pets"}, want: `CREATE TABLE "app"."users"`},
		{name: "include by the written name", selector: []string{"--include", "app.users"}, want: `CREATE TABLE "app"."users"`},
		{name: "a typed selector", selector: []string{"--exclude", "app.pets[type=table]"}, want: `CREATE TABLE "app"."users"`},
		{name: "an object name alone", selector: []string{"--exclude", "pets"}, want: `CREATE TABLE "users"`},
		{name: "every schema", selector: []string{"--exclude", "*.pets"}, want: `CREATE TABLE "users"`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			document, empty := writeRunSchemaFixture(c, "app")
			args := []string{"schema", "diff",
				"--from", "file://" + empty, "--to", "file://" + document, "--dev-url", "sqlite://dev?mode=memory"}

			stdout, stderr, err := runMigrateDiffExclude(atlascompatpolicy.Full(), append(args, test.selector...)...)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
			c.Check(stdout, qt.Contains, test.want)
			c.Check(stdout, qt.Not(qt.Contains), "pets")
		})
	}
}

// qualifiedTablePattern reads the table name out of a generated statement that
// creates a table in schema app.
var qualifiedTablePattern = regexp.MustCompile(`(?m)^CREATE TABLE "app"\."([^"]+)"`)

// TestMigrateDiffExcludeReachesTheWrittenSchema is the `migrate diff` half: the
// migration does not create the table the selector leaves out.
func TestMigrateDiffExcludeReachesTheWrittenSchema(t *testing.T) {
	t.Setenv(migrateDiffExcludeVar, "app.pets")
	c := qt.New(t)
	document, _ := writeRunSchemaFixture(c, "app")
	migrations := filepath.Join(t.TempDir(), "migrations")

	_, stderr, err := runMigrateDiffExclude(atlascompatpolicy.Full(), "migrate", "diff", "init",
		"--dir", "file://"+migrations, "--to", "file://"+document, "--dev-url", "sqlite://dev?mode=memory")

	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	c.Check(generatedNames(c, migrations, qualifiedTablePattern), qt.DeepEquals, []string{"users"})
}
