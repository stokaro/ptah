//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/clirun"
)

// yamlConstraintTableFiles are the sources of the YAML constraint table tests,
// by file name: items.sql declares table items, and keys.yaml declares no
// table and a primary key on items; the other YAML files declare items and
// put the key on a table they do not declare.
var yamlConstraintTableFiles = map[string]string{
	"items.sql": "CREATE TABLE items (id INT NOT NULL);\n",
	"keys.yaml": "constraints:\n  items_pk:\n    table: items\n    type: PRIMARY KEY\n    columns: [id]\n",
	"nosuch.yaml": "tables:\n  items:\n    columns:\n      id:\n        type: INT\n        not_null: true\n" +
		"constraints:\n  items_pk:\n    table: nosuch\n    type: PRIMARY KEY\n    columns: [id]\n",
	"upper.yaml": "tables:\n  items:\n    columns:\n      id:\n        type: INT\n        not_null: true\n" +
		"constraints:\n  items_pk:\n    table: ITEMS\n    type: PRIMARY KEY\n    columns: [id]\n",
}

// A render refuses a YAML constraint whose table names no table the schema
// declares, and writes nothing to stdout. The render writes a primary key
// inside its table's CREATE TABLE, so without the refusal it renders the table
// with no key and exits 0, on PostgreSQL and MySQL alike.
func TestSchemaRenderRefusesAYAMLConstraintOnAnUndeclaredTableE2E(t *testing.T) {
	tests := []struct {
		name, dialect, file, table string
	}{
		{name: "another name on PostgreSQL", dialect: platform.Postgres, file: "nosuch.yaml", table: "nosuch"},
		{name: "another letter case on PostgreSQL", dialect: platform.Postgres, file: "upper.yaml", table: "ITEMS"},
		{name: "another name on MySQL", dialect: platform.MySQL, file: "nosuch.yaml", table: "nosuch"},
		{name: "another letter case on MySQL", dialect: platform.MySQL, file: "upper.yaml", table: "ITEMS"},
		{name: "a constraints file alone", dialect: platform.Postgres, file: "keys.yaml", table: "items"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			writeFiles(c, dir, yamlConstraintTableFiles)

			run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
				"schema", "render", "--dialect", test.dialect, "--schema-file", test.file)

			c.Assert(run.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stderr, qt.Contains, `error rendering `+test.dialect+` schema: constraint "items_pk" names table "`+
				test.table+`", which the schema does not declare`)
			c.Assert(run.Stdout, qt.Equals, "")
		})
	}
}

// The control: a composite merges its sources before the render, so the
// constraint of keys.yaml finds the table items.sql declares, and the key is
// in the table's CREATE TABLE.
func TestSchemaRenderKeepsAYAMLConstraintOnATableOfAnotherSourceE2E(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	writeFiles(c, dir, yamlConstraintTableFiles)

	run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
		"schema", "render", "--dialect", platform.Postgres, "--schema-file", "items.sql", "--schema-file", "keys.yaml")

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stdout, qt.Contains, `CONSTRAINT "items_pk" PRIMARY KEY ("id")`)
}
