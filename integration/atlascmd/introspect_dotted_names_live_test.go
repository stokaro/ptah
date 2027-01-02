//go:build integration

package atlas_test

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/root"
	"ptah.run/internal/dbtarget"
)

// dottedNamesPostgreSQL are the objects of one schema whose names hold a dot, and two
// tables that derive one Go name. {S} is where a schema stands in front of a
// name.
var dottedNamesPostgreSQL = []string{
	`CREATE TYPE {S}"mood.v" AS ENUM ('ok', 'bad')`,
	`CREATE DOMAIN {S}"note.v" AS text`,
	`CREATE TYPE {S}"addr.v" AS (zip integer)`,
	`CREATE TYPE {S}mood AS ENUM ('ok')`,
	`CREATE TABLE {S}"x_linux.v2" (id integer PRIMARY KEY, "a.b" integer, m {S}"mood.v", n {S}"note.v", a {S}"addr.v", p {S}mood)`,
	`CREATE INDEX "i.x" ON {S}"x_linux.v2" ("a.b")`,
	`CREATE TABLE {S}"foo.a" (id integer PRIMARY KEY, x integer REFERENCES {S}"x_linux.v2" (id))`,
	`CREATE TABLE {S}foo_a (id integer PRIMARY KEY)`,
	`CREATE VIEW {S}"v.x" AS SELECT id FROM {S}"x_linux.v2"`,
	`CREATE SEQUENCE {S}"s.x"`,
	`INSERT INTO {S}"x_linux.v2" (id, m, n, a, p) VALUES (1, 'bad', 'n', ROW(7), 'ok'), (2, 'ok', 'n', ROW(8), 'ok')`,
	`INSERT INTO {S}"foo.a" VALUES (1, 2)`,
	`INSERT INTO {S}foo_a VALUES (1)`,
}

// TestIntrospectedModelsKeepObjectsWithADotInTheirNamesPostgreSQL applies the
// models `ptah introspect` writes to the database they were read from. A name
// that reads back as another one makes the apply create that object and drop
// the real one, so the plan has to be empty and the rows have to be there. In
// a schema that the URL does not name, the models have to say it for each kind.
func TestIntrospectedModelsKeepObjectsWithADotInTheirNamesPostgreSQL(t *testing.T) {
	c := qt.New(t)
	postgres := dbtarget.URL(c, dbtarget.PostgreSQL)
	tests := []struct {
		name, schema string
		setup, args  []string
	}{
		{name: "the default schema"},
		{name: "a schema given with --schemas", schema: "app.", setup: []string{"CREATE SCHEMA app"}, args: []string{"--schemas", "app"}},
		{name: "a schema with a dot in its name", schema: `"s.x".`, setup: []string{`CREATE SCHEMA "s.x"`}, args: []string{"--schemas", "s.x"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			url := newCleanGateDatabase(c, postgres, append(test.setup, inSchema(test.schema, dottedNamesPostgreSQL)...))

			applied := applyIntrospectedModels(c, url, test.args...)

			c.Assert(applied, qt.Contains, "Schema is synced, no changes to be made")
			c.Assert(namedSchemaCount(c, url, `SELECT sum((a).zip) FROM `+test.schema+`"x_linux.v2" WHERE m IN ('ok', 'bad')`), qt.Equals, 15)
			c.Assert(namedSchemaCount(c, url, `SELECT count(*) FROM `+test.schema+`"foo.a" JOIN `+test.schema+`foo_a USING (id)`), qt.Equals, 1)
		})
	}
}

// TestIntrospectedModelsKeepObjectsWithADotInTheirNamesMySQL is the same on an
// engine whose schema is a database, where a bare dot names an object of
// another database, which a URL of one database refuses.
func TestIntrospectedModelsKeepObjectsWithADotInTheirNamesMySQL(t *testing.T) {
	c := qt.New(t)
	url := createSkipMySQLDatabase(c, dbtarget.URL(c, dbtarget.MySQLAdmin), "ptah7654_dotted")
	for _, statement := range []string{
		"CREATE TABLE `x_linux.v2` (id int PRIMARY KEY, `a.b` int, m enum('ok', 'bad'))",
		"CREATE INDEX `i.x` ON `x_linux.v2` (`a.b`)",
		"CREATE TABLE `foo.a` (id int PRIMARY KEY, x int, CONSTRAINT `f.x` FOREIGN KEY (x) REFERENCES `x_linux.v2` (id))",
		"CREATE TABLE foo_a (id int PRIMARY KEY)",
		"CREATE VIEW `v.x` AS SELECT id FROM `x_linux.v2`",
		"CREATE TRIGGER `t.x` BEFORE INSERT ON `x_linux.v2` FOR EACH ROW SET NEW.`a.b` = 7",
		"CREATE PROCEDURE `p.x`() SELECT 1",
		"INSERT INTO `x_linux.v2` (id, m) VALUES (1, 'bad'), (2, 'ok')",
		"INSERT INTO `foo.a` VALUES (1, 2)",
		"INSERT INTO foo_a VALUES (1)",
	} {
		namedSchemaExec(c, url, statement)
	}

	applied := applyIntrospectedModels(c, url)

	c.Assert(applied, qt.Contains, "Schema is synced, no changes to be made")
	c.Assert(namedSchemaCount(c, url, "SELECT sum(`a.b`) FROM `x_linux.v2` JOIN `v.x` USING (id)"), qt.Equals, 14)
	c.Assert(namedSchemaCount(c, url, "SELECT count(*) FROM `foo.a` JOIN foo_a USING (id)"), qt.Equals, 1)
}

// applyIntrospectedModels writes the database at url as Go models, applies the
// models to it, and returns what the apply printed. args are arguments of both
// commands.
func applyIntrospectedModels(c *qt.C, url string, args ...string) string {
	c.Helper()
	models := filepath.Join(c.TempDir(), "models")
	run := func(command ...string) string {
		var output bytes.Buffer
		cmd := root.NewRootCommand()
		cmd.SetOut(&output)
		cmd.SetErr(&output)
		cmd.SetArgs(append(command, args...))
		c.Assert(cmd.ExecuteContext(c.Context()), qt.IsNil, qt.Commentf("%v\n%s", command, output.String()))
		return output.String()
	}
	run("introspect", "--db-url", url, "--output", models, "--package", "models")
	return run("schema", "apply", "--db-url", url, "--root-dir", models, "--auto-approve")
}

// inSchema writes prefix, a schema and a dot, at every place the statements
// mark for one.
func inSchema(prefix string, statements []string) []string {
	placed := make([]string, 0, len(statements))
	for _, statement := range statements {
		placed = append(placed, strings.ReplaceAll(statement, "{S}", prefix))
	}
	return placed
}
