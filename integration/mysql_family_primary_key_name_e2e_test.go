//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// mysqlFamilyKeyNameSources name the primary key of items items_pk in each
// format that carries a key name, by file name: SQL and DBML on the table,
// YAML in a constraint of the table, HCL in a primary_key label, and a Go
// annotation in the directory go.
var mysqlFamilyKeyNameSources = map[string]string{
	"s.sql":  "CREATE TABLE items (id INT NOT NULL, CONSTRAINT items_pk PRIMARY KEY (id));\n",
	"s.dbml": "Table items {\n  id int [not null]\n  indexes {\n    id [pk, name: \"items_pk\"]\n  }\n}\n",
	"s.yaml": "tables:\n  items:\n    columns:\n      id:\n        type: INT\n        not_null: true\n" +
		"    constraints:\n      items_pk:\n        type: PRIMARY KEY\n        columns: [id]\n",
	"s.hcl": "schema \"main\" {}\ntable \"items\" {\n  schema = schema.main\n  column \"id\" {\n    null = false\n    type = int\n  }\n" +
		"  primary_key \"items_pk\" {\n    columns = [column.id]\n  }\n}\n",
	filepath.Join("go", "items.go"): "package entities\n\n//ptah:schema:table name=\"items\"\ntype Item struct {\n" +
		"\t//ptah:schema:field name=\"id\" type=\"INT\" not_null=\"true\"\n\tID int\n" +
		"\t//ptah:schema:constraint name=\"items_pk\" type=\"PRIMARY KEY\" columns=\"id\"\n\t_ int\n}\n",
}

// writeMySQLFamilyKeyNameSources writes mysqlFamilyKeyNameSources into a new
// directory and returns it.
func writeMySQLFamilyKeyNameSources(c *qt.C) string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.Mkdir(filepath.Join(dir, "go"), 0o750), qt.IsNil)
	for name, content := range mysqlFamilyKeyNameSources {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
	}
	return dir
}

// mysqlFamilyKeyNameServers are the servers the apply tests run on, with the
// dialect each names in a refusal.
var mysqlFamilyKeyNameServers = []struct {
	name    string
	engine  dbtarget.Engine
	dialect string
}{
	{name: "MySQL", engine: dbtarget.MySQLAdmin, dialect: platform.MySQL},
	{name: "MariaDB", engine: dbtarget.MariaDBAdmin, dialect: platform.MariaDB},
}

// A render for MySQL or MariaDB refuses a primary key name other than PRIMARY
// in every format that carries one, and writes nothing to stdout. Both servers
// accept CONSTRAINT items_pk PRIMARY KEY and keep the key as PRIMARY, so
// without the refusal the statement renders and the name is lost without a
// word. The HCL reader refuses the label as it parses.
func TestSchemaRenderRefusesAMySQLFamilyPrimaryKeyNameE2E(t *testing.T) {
	const refusal = `the engine cannot give the primary key that name: table "items" declares primary key "items_pk", ` +
		`and %[1]s names every primary key PRIMARY, so the key cannot carry the name; remove the name`
	const label = `primary_key label "items_pk": %[1]s names every primary key PRIMARY, so the key cannot carry the name; ` +
		`remove the label`
	tests := []struct {
		name, dialect, want string
		source              []string
	}{
		{name: "SQL on MySQL", dialect: platform.MySQL, source: []string{"--schema-file", "s.sql"}, want: refusal},
		{name: "DBML on MySQL", dialect: platform.MySQL, source: []string{"--schema-file", "s.dbml"}, want: refusal},
		{name: "YAML on MySQL", dialect: platform.MySQL, source: []string{"--schema-file", "s.yaml"}, want: refusal},
		{name: "HCL on MySQL", dialect: platform.MySQL, source: []string{"--schema-file", "s.hcl"}, want: label},
		{name: "Go on MySQL", dialect: platform.MySQL, source: []string{"--root-dir", "go"}, want: refusal},
		{name: "SQL on MariaDB", dialect: platform.MariaDB, source: []string{"--schema-file", "s.sql"}, want: refusal},
		{name: "DBML on MariaDB", dialect: platform.MariaDB, source: []string{"--schema-file", "s.dbml"}, want: refusal},
		{name: "YAML on MariaDB", dialect: platform.MariaDB, source: []string{"--schema-file", "s.yaml"}, want: refusal},
		{name: "HCL on MariaDB", dialect: platform.MariaDB, source: []string{"--schema-file", "s.hcl"}, want: label},
		{name: "Go on MariaDB", dialect: platform.MariaDB, source: []string{"--root-dir", "go"}, want: refusal},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := writeMySQLFamilyKeyNameSources(c)

			run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
				append([]string{"schema", "render", "--dialect", test.dialect}, test.source...)...)

			c.Assert(run.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stderr, qt.Contains, fmt.Sprintf(test.want, test.dialect))
			c.Assert(run.Stdout, qt.Equals, "")
		})
	}
}

// An apply to MySQL or MariaDB refuses a schema naming the primary key
// items_pk before it plans, and the database stays empty, read back from the
// catalog. A SQL file is refused as it loads for the server's dialect; Go
// entities load with no dialect, so the comparison refuses the name. Without
// the refusal the table is created with the key named PRIMARY, and the name
// the schema wrote is gone.
func TestSchemaApplyRefusesAMySQLFamilyPrimaryKeyNameE2E(t *testing.T) {
	sources := []struct {
		name string
		args []string
	}{
		{name: "SQL", args: []string{"--schema-file", "s.sql"}},
		{name: "Go", args: []string{"--root-dir", "go"}},
	}
	for _, server := range mysqlFamilyKeyNameServers {
		for _, source := range sources {
			t.Run(server.name+" "+source.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, server.engine)
				name, url := scratch.database(c, "pk_name")
				dir := writeMySQLFamilyKeyNameSources(c)

				run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
					append([]string{"schema", "apply", "--db-url", url, "--auto-approve"}, source.args...)...)

				c.Assert(run.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
				c.Assert(run.Stderr, qt.Contains, `table "items" declares primary key "items_pk", and `+server.dialect+
					` names every primary key PRIMARY, so the key cannot carry the name; remove the name`)
				c.Assert(mySQLTableCount(c, c.Context(), scratch.admin, name, "items"), qt.Equals, 0)
			})
		}
	}
}

// ptah-compat refuses the SQL file as it loads the --to schema, and the
// database stays empty, read back from the catalog. Measured on MySQL 8.4.13
// and MariaDB 12.3.3, the community binary v1.4.0 replays the file on the dev
// database, applies it with exit 0 and creates the key under the name PRIMARY,
// and its next diff reports the schemas synced: the name the file wrote is
// gone without a word. Ptah is stricter here, deliberately.
func TestCompatSchemaApplyRefusesAMySQLFamilyPrimaryKeyNameE2E(t *testing.T) {
	for _, server := range mysqlFamilyKeyNameServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, server.engine)
			name, url := scratch.database(c, "pk_name")
			_, dev := scratch.database(c, "pk_name_dev")
			dir := writeMySQLFamilyKeyNameSources(c)

			run := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir},
				"schema", "apply", "--url", url, "--to", "file://s.sql", "--dev-url", dev, "--auto-approve")

			c.Assert(run.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stderr, qt.Contains, `load --to schema: the engine cannot give the primary key that name: `+
				`table "items" declares primary key "items_pk", and `+server.dialect+
				` names every primary key PRIMARY, so the key cannot carry the name; remove the name`)
			c.Assert(mySQLTableCount(c, c.Context(), scratch.admin, name, "items"), qt.Equals, 0)
		})
	}
}

// The control: a schema that names the key PRIMARY, the name the server gives
// every primary key, applies, and the catalog holds the key under that name.
func TestSchemaApplyKeepsTheMySQLFamilyPrimaryKeyNameE2E(t *testing.T) {
	for _, server := range mysqlFamilyKeyNameServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, server.engine)
			name, url := scratch.database(c, "pk_name")
			dir := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "s.sql"),
				[]byte("CREATE TABLE items (id INT NOT NULL, CONSTRAINT `PRIMARY` PRIMARY KEY (id));\n"), 0o600), qt.IsNil)

			run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
				"schema", "apply", "--db-url", url, "--schema-file", "s.sql", "--auto-approve")

			c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			var constraint string
			c.Assert(scratch.admin.QueryRowContext(c.Context(), "SELECT constraint_name FROM information_schema.table_constraints "+
				"WHERE table_schema = ? AND table_name = 'items' AND constraint_type = 'PRIMARY KEY'", name).Scan(&constraint), qt.IsNil)
			c.Assert(constraint, qt.Equals, "PRIMARY")
		})
	}
}
