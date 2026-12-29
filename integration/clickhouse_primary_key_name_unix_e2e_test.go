//go:build integration && unix

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// namedPrimaryKeySources are the schema sources the tests in this file read:
// one table items whose primary key is named items_pk, in SQL, DBML and HCL.
var namedPrimaryKeySources = map[string]string{
	"s.sql": "CREATE TABLE items (id INTEGER, CONSTRAINT items_pk PRIMARY KEY (id));\n",
	"s.dbml": `Table items {
  id integer
  indexes {
    id [pk, name: "items_pk"]
  }
}
`,
	"s.hcl": `schema "main" {}
table "items" {
  schema = schema.main
  column "id" {
    type = int
  }
  primary_key "items_pk" {
    columns = [column.id]
  }
}
`,
}

// writeNamedPrimaryKeySources writes namedPrimaryKeySources into a new
// directory and returns it.
func writeNamedPrimaryKeySources(c *qt.C) string {
	c.Helper()
	dir := c.TempDir()
	for name, content := range namedPrimaryKeySources {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
	}
	return dir
}

// A render refuses a primary key name for each target that cannot carry it:
// ClickHouse, whose primary key is a clause of the table and has no name, and
// MySQL, which names every primary key PRIMARY. The refusal holds whichever way
// the schema arrives: a SQL, DBML or HCL file with no dialect, which renders
// every review target and stops at the first that cannot carry the name,
// ClickHouse, and the output of --schema-cmd for one target. Nothing is written to
// stdout. Without the refusal in the render the statement drops the name
// without a word. The schema command is cat, so the test runs where it exists.
func TestSchemaRenderRefusesAPrimaryKeyNameTheTargetCannotCarryE2E(t *testing.T) {
	const (
		clickhouse = "clickhouse keeps no name for a primary key, which is a clause of the table"
		mysql      = "mysql names every primary key PRIMARY"
	)
	tests := []struct {
		name, target, reason, table string
		args                        []string
	}{
		{name: "SQL file, no dialect", args: []string{"--schema-file", "s.sql"}, target: "clickhouse", reason: clickhouse, table: "items"},
		{name: "DBML file, no dialect", args: []string{"--schema-file", "s.dbml"}, target: "clickhouse", reason: clickhouse, table: "items"},
		{name: "HCL label, no dialect", args: []string{"--schema-file", "s.hcl"}, target: "clickhouse", reason: clickhouse, table: "main.items"},
		{
			name:   "schema command, ClickHouse",
			args:   []string{"--dialect", "clickhouse", "--allow-config-exec", "--schema-cmd", "cat s.sql"},
			target: "clickhouse", reason: clickhouse, table: "items",
		},
		{
			name:   "schema command, MySQL",
			args:   []string{"--dialect", "mysql", "--allow-config-exec", "--schema-cmd", "cat s.sql"},
			target: "mysql", reason: mysql, table: "items",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := writeNamedPrimaryKeySources(c)

			run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, append([]string{"schema", "render"}, test.args...)...)

			c.Assert(run.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stderr, qt.Contains, `error rendering `+test.target+` schema: the engine cannot give the primary key that name: `+
				`table "`+test.table+`" declares primary key "items_pk", and `+test.reason+`, so the key cannot carry the name; `+
				`remove the name`)
			c.Assert(run.Stdout, qt.Equals, "")
		})
	}
}

// The control: the same schema command renders for PostgreSQL, which keeps
// the name, so the refusal belongs to the targets that cannot carry it.
func TestSchemaRenderKeepsAPostgreSQLPrimaryKeyNameFromASchemaCommandE2E(t *testing.T) {
	c := qt.New(t)
	dir := writeNamedPrimaryKeySources(c)

	run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
		"schema", "render", "--dialect", "postgres", "--allow-config-exec", "--schema-cmd", "cat s.sql")

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stdout, qt.Contains, `CONSTRAINT "items_pk" PRIMARY KEY ("id")`)
}

// A compatibility apply whose desired state is a data "external_schema"
// program refuses a primary key name on ClickHouse before planning, and the
// target stays empty. The program's output reaches the comparison without the
// schema file loader, so the comparison refuses the name itself. Without it
// the plan creates the table and the name is lost without a word.
func TestCompatSchemaApplyRefusesAClickHousePrimaryKeyNameFromAnExternalSchemaE2E(t *testing.T) {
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
			target := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dev := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeNamedPrimaryKeySources(c)
			c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), []byte(`data "external_schema" "app" {
  program = ["cat", "s.sql"]
}
env "local" {
  src = data.external_schema.app.url
  url = "`+target+`"
  dev = "`+dev+`"
}
`), 0o600), qt.IsNil)

			run := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "schema", "apply", "--env", "local", "--auto-approve")

			c.Assert(run.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stderr, qt.Contains, `table "items" declares primary key "items_pk", and clickhouse keeps no name for a `+
				`primary key, which is a clause of the table, so the key cannot carry the name; remove the name`)
			c.Assert(catalogReadBack(c, target, []string{
				"SELECT toString(count()) FROM system.tables WHERE database = currentDatabase()",
			}), qt.DeepEquals, [][]string{{"0"}})
		})
	}
}
