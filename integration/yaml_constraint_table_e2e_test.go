//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// yamlConstraintTableFiles are the sources of the YAML constraint table tests,
// by file name: items.sql declares table items, keys.yaml declares no table
// and a primary key on items, and declared.yaml declares items with a unique
// key on it; the other YAML files declare items and put the key on a table
// they do not declare.
var yamlConstraintTableFiles = map[string]string{
	"items.sql": "CREATE TABLE items (id INT NOT NULL);\n",
	"declared.yaml": "tables:\n  items:\n    columns:\n      id:\n        type: INT\n        not_null: true\n" +
		"constraints:\n  items_u:\n    table: items\n    type: UNIQUE\n    columns: [id]\n",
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

// yamlConstraintTableRefusal is the refusal of nosuch.yaml.
const yamlConstraintTableRefusal = `constraint "items_pk" names table "nosuch", which the schema does not declare; ` +
	`a table is named as the schema declares it, letter case and schema included`

// An apply to MySQL refuses the constraint before it plans, and the database
// stays empty, read back from the catalog. Without the refusal the plan
// creates items and then fails with error 1146 on ALTER TABLE nosuch, and
// items stays behind.
func TestSchemaApplyRefusesAYAMLConstraintOnAnUndeclaredTableE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
	name, url := scratch.database(c, "ct_apply")
	dir := c.TempDir()
	writeFiles(c, dir, yamlConstraintTableFiles)

	run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
		"schema", "apply", "--db-url", url, "--schema-file", "nosuch.yaml", "--auto-approve")

	c.Assert(run.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stderr, qt.Contains, yamlConstraintTableRefusal)
	c.Assert(mySQLTableCount(c, c.Context(), scratch.admin, name, "items"), qt.Equals, 0)
}

// The control: the constraint naming the table the file declares applies, so
// the table count above reads a database the apply would have changed.
func TestSchemaApplyKeepsAYAMLConstraintOnADeclaredTableE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
	name, url := scratch.database(c, "ct_apply")
	dir := c.TempDir()
	writeFiles(c, dir, yamlConstraintTableFiles)

	run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
		"schema", "apply", "--db-url", url, "--schema-file", "declared.yaml", "--auto-approve")

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(mySQLTableCount(c, c.Context(), scratch.admin, name, "items"), qt.Equals, 1)
}

// A diff refuses the constraint and prints no statement, from a database to
// the file and between two files. Without the refusal it prints CREATE TABLE
// items and ALTER TABLE nosuch, a plan the server refuses, and exits 0.
func TestSchemaDiffRefusesAYAMLConstraintOnAnUndeclaredTableE2E(t *testing.T) {
	// from is the --from value, with {url} standing for the database.
	tests := []struct {
		name string
		from string
	}{
		{name: "from a database", from: "{url}"},
		{name: "from a file", from: "file://items.sql"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
			_, url := scratch.database(c, "ct_diff")
			_, dev := scratch.database(c, "ct_diff_dev")
			dir := c.TempDir()
			writeFiles(c, dir, yamlConstraintTableFiles)

			run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
				"schema", "diff", "--from", strings.ReplaceAll(test.from, "{url}", url),
				"--to", "file://nosuch.yaml", "--dev-url", dev)

			c.Assert(run.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(run.Stderr, qt.Contains, yamlConstraintTableRefusal)
			c.Assert(run.Stdout, qt.Equals, "")
		})
	}
}

// A pinned search path keeps table names bare in the plan. A constraint
// attached through that schema must still bind to the table in both commands.
func TestSchemaApplyAndDiffBindAQualifiedYAMLConstraintE2E(t *testing.T) {
	c := qt.New(t)
	adminURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	admin := postgresAdmin(c, adminURL)
	dbURL := postgresDevURL(c, admin, adminURL)
	dir := c.TempDir()
	writeFiles(c, dir, yamlConstraintTableFiles)
	qualified := strings.Replace(yamlConstraintTableFiles["declared.yaml"], "table: items", "table: public.items", 1)
	writeFiles(c, dir, map[string]string{"qualified.yaml": qualified})
	options := clirun.Options{Dir: dir}

	diff := clirun.Run(c, clirun.Ptah, options,
		"schema", "diff", "--from", "file://items.sql", "--to", "file://qualified.yaml", "--dev-url", dbURL)
	c.Assert(diff.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", diff.Stdout, diff.Stderr))
	c.Assert(diff.Stdout, qt.Contains, `ALTER TABLE "items" ADD CONSTRAINT "items_u" UNIQUE ("id")`)

	applied := clirun.Run(c, clirun.Ptah, options,
		"schema", "apply", "--db-url", dbURL, "--schema-file", "qualified.yaml", "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	synced := clirun.Run(c, clirun.Ptah, options,
		"schema", "diff", "--from", dbURL, "--to", "file://qualified.yaml")
	c.Assert(synced.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", synced.Stdout, synced.Stderr))
	c.Assert(synced.Stdout, qt.Contains, "Schemas are synced")
}

// Excluding a table cannot erase a typo in a separate constraint's owner.
// The same validation applies to the starting and desired diff documents.
func TestSchemaSelectionCannotHideAnOrphanYAMLConstraintE2E(t *testing.T) {
	c := qt.New(t)
	adminURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	dev := postgresDevURL(c, postgresAdmin(c, adminURL), adminURL)
	dir := c.TempDir()
	writeFiles(c, dir, yamlConstraintTableFiles)
	options := clirun.Options{Dir: dir}
	tests := []struct {
		name string
		args []string
	}{
		{name: "apply", args: []string{"apply", "--db-url", dev, "--schema-file", "nosuch.yaml", "--auto-approve"}},
		{name: "diff from an orphan", args: []string{"diff", "--from", "file://nosuch.yaml", "--to", "file://declared.yaml", "--dev-url", dev}},
		{name: "diff to an orphan", args: []string{"diff", "--from", "file://declared.yaml", "--to", "file://nosuch.yaml", "--dev-url", dev}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			args := append(append([]string{"schema"}, test.args...), "--exclude", "items")

			run := clirun.Run(c, clirun.Ptah, options, args...)

			c.Assert(run.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(run.Stderr, qt.Contains, yamlConstraintTableRefusal)
			c.Assert(run.Stdout, qt.Equals, "")
		})
	}
}

// Migration selection cannot discard an orphan before the planner sees it.
// Neither command writes migration files for the invalid declaration.
func TestMigrationSelectionCannotHideAnOrphanYAMLConstraintE2E(t *testing.T) {
	c := qt.New(t)
	adminURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	dev := postgresDevURL(c, postgresAdmin(c, adminURL), adminURL)
	tests := []struct {
		name   string
		target clirun.Target
		env    []string
		args   []string
	}{
		{name: "native generate", target: clirun.Ptah,
			args: []string{"migrations", "generate", "--db-url", dev, "--schema-file", "nosuch.yaml",
				"--migrations-dir", "migrations", "--exclude", "items"}},
		{name: "compat diff", target: clirun.Compat, env: []string{"PTAH_ATLAS_MIGRATE_DIFF_EXCLUDE=items"},
			args: []string{"migrate", "diff", "--dev-url", dev, "--to", "file://nosuch.yaml", "--dir", "file://migrations"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			writeFiles(c, dir, yamlConstraintTableFiles)
			c.Assert(os.Mkdir(filepath.Join(dir, "migrations"), 0o750), qt.IsNil)
			options := clirun.Options{Dir: dir, Env: append(clirun.WithoutPtahVariables(os.Environ()), test.env...)}

			run := clirun.Run(c, test.target, options, test.args...)

			c.Assert(run.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(run.Stderr, qt.Contains, yamlConstraintTableRefusal)
			written, err := os.ReadDir(filepath.Join(dir, "migrations"))
			c.Assert(err, qt.IsNil)
			for _, entry := range written {
				c.Assert(filepath.Ext(entry.Name()), qt.Not(qt.Equals), ".sql")
			}
		})
	}
}

// A migration generated without a shadow database refuses the constraint and
// writes no file. Without the refusal it writes an up migration that fails at
// `migrations up`, since nothing checks the statements before they are
// written.
func TestMigrationsGenerateRefusesAYAMLConstraintOnAnUndeclaredTableE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
	_, url := scratch.database(c, "ct_generate")
	dir := c.TempDir()
	writeFiles(c, dir, yamlConstraintTableFiles)
	c.Assert(os.Mkdir(filepath.Join(dir, "migrations"), 0o750), qt.IsNil)

	run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
		"migrations", "generate", "--db-url", url, "--schema-file", "nosuch.yaml", "--migrations-dir", "migrations")

	c.Assert(run.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stderr, qt.Contains, yamlConstraintTableRefusal)
	written, err := os.ReadDir(filepath.Join(dir, "migrations"))
	c.Assert(err, qt.IsNil)
	c.Assert(written, qt.HasLen, 0)
}

// yamlConstraintTableSum is the atlas.sum of a directory holding
// 20250101000000_init.sql as yamlConstraintTableInit writes it.
const (
	yamlConstraintTableInit = "CREATE TABLE `items` (`id` int NOT NULL);\n"
	yamlConstraintTableSum  = "h1:uYV4BQC7JL89sktv4Lkk1GczXbxDwMHH92touWR2s2Q=\n" +
		"20250101000000_init.sql h1:eByjAsW8X4xLdSwc2EzyesM7V6i7wAGdAB0TTtyynE4=\n"
)

// ptah-compat refuses the constraint as it compares the --to schema with the
// replayed directory, writes no migration and leaves atlas.sum as it was.
// Without the refusal it writes ALTER TABLE nosuch into a new migration and
// adds the file to atlas.sum, and the migration fails where it is applied.
func TestCompatMigrateDiffRefusesAYAMLConstraintOnAnUndeclaredTableE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
	_, dev := scratch.database(c, "ct_compat_dev")
	dir := c.TempDir()
	writeFiles(c, dir, yamlConstraintTableFiles)
	c.Assert(os.Mkdir(filepath.Join(dir, "migrations"), 0o750), qt.IsNil)
	writeFiles(c, dir, map[string]string{
		filepath.Join("migrations", "20250101000000_init.sql"): yamlConstraintTableInit,
		filepath.Join("migrations", "atlas.sum"):               yamlConstraintTableSum,
	})

	run := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir},
		"migrate", "diff", "--dir", "file://migrations", "--to", "file://nosuch.yaml", "--dev-url", dev)

	c.Assert(run.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stderr, qt.Contains, yamlConstraintTableRefusal)
	written, err := os.ReadDir(filepath.Join(dir, "migrations"))
	c.Assert(err, qt.IsNil)
	c.Assert(written, qt.HasLen, 2)
	sum, err := os.ReadFile(filepath.Join(dir, "migrations", "atlas.sum"))
	c.Assert(err, qt.IsNil)
	c.Assert(string(sum), qt.Equals, yamlConstraintTableSum)
}
