package atlas_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/atlas/internal/atlastest"
	"ptah.run/internal/envbool/envbooltest"
)

// schemaModeFixture writes a project whose env carries the given mode body over
// a database holding two tables and a view, and a desired schema declaring one
// table, and makes the directory the working one.
func schemaModeFixture(t *testing.T, mode string) string {
	t.Helper()
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), fmt.Appendf(nil, `env "local" {
  url = "sqlite://t.db"
  dev = "sqlite://dev?mode=memory"
  schema {
    src = "file://schema.sql"
    mode {
%s    }
  }
}
`, mode), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "schema.sql"),
		[]byte("CREATE TABLE users (id integer NOT NULL PRIMARY KEY);\n"), 0o600), qt.IsNil)
	for _, statement := range []string{
		"CREATE TABLE users (id integer NOT NULL PRIMARY KEY)",
		"CREATE TABLE orders (id integer NOT NULL PRIMARY KEY)",
		"CREATE VIEW orders_view AS SELECT id FROM orders",
	} {
		atlastest.SeedSQLiteDBAt(t, filepath.Join(dir, "t.db"), statement)
	}
	t.Chdir(dir)
	return dir
}

// TestAtlasSchemaApply_SchemaMode_HappyPath applies an env whose mode leaves
// every object out, or leaves the views out, over a database holding objects the
// desired schema does not declare. Nothing is dropped. The rows that name a
// kind the database holds nothing of must not be refused for matching nothing.
func TestAtlasSchemaApply_SchemaMode_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		mode string
	}{
		{name: "objects off", mode: "objects = false\nroles = true\n"},
		{name: "schemas off", mode: "schemas = false\n"},
		{name: "schemas and objects off", mode: "schemas = false\nobjects = false\n"},
		{name: "tables and views off", mode: "tables = false\nviews = false\n"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			envbooltest.Unset(atlascompatpolicy.StrictCompatEnvVar)(t)
			dir := schemaModeFixture(t, test.mode)

			stdout, stderr, err := atlastest.RunCompat("schema", "apply", "--env", "local", "--auto-approve")

			c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
			c.Assert(stdout, qt.Contains, "Schema is synced, no changes to be made")
			c.Assert(stderr, qt.Not(qt.Contains), "matched no objects")
			c.Assert(atlastest.CompatTableNames(c, filepath.Join(dir, "t.db")), qt.DeepEquals, []string{"orders", "users"})
		})
	}
}

// TestAtlasSchema_SchemaMode_KindsTheDatabaseLacks reads the settings that name
// kinds this database holds nothing of: the plan is the one the other objects
// ask for, and the setting is neither refused nor warned about.
func TestAtlasSchema_SchemaMode_KindsTheDatabaseLacks(t *testing.T) {
	c := qt.New(t)
	envbooltest.Unset(atlascompatpolicy.StrictCompatEnvVar)(t)
	schemaModeFixture(t, "types = false\nfuncs = false\n")

	stdout, stderr, err := atlastest.RunCompat("schema", "apply", "--env", "local", "--dry-run")

	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
	c.Assert(stdout, qt.Contains, `DROP TABLE "orders"`)
	c.Assert(stderr, qt.Not(qt.Contains), "matched no objects")
}

// TestAtlasSchema_SchemaMode_ObjectsOffKeepsTables reads objects = false
// without roles = true as leaving out only what it names: the table the desired
// schema does not declare is still planned.
func TestAtlasSchema_SchemaMode_ObjectsOffKeepsTables(t *testing.T) {
	c := qt.New(t)
	envbooltest.Unset(atlascompatpolicy.StrictCompatEnvVar)(t)
	schemaModeFixture(t, "objects = false\n")

	stdout, stderr, err := atlastest.RunCompat("schema", "apply", "--env", "local", "--dry-run")

	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
	c.Assert(stdout, qt.Contains, `DROP TABLE "orders"`)
	c.Assert(stderr, qt.Not(qt.Contains), "matched no objects")
}

// TestAtlasSchema_SchemaMode_FailurePath refuses the contradiction before any
// database is read.
func TestAtlasSchema_SchemaMode_FailurePath(t *testing.T) {
	c := qt.New(t)
	envbooltest.Unset(atlascompatpolicy.StrictCompatEnvVar)(t)
	dir := schemaModeFixture(t, "schemas = false\ntables = true\n")

	stdout, _, err := atlastest.RunCompat("schema", "apply", "--env", "local", "--auto-approve")

	c.Assert(err, qt.ErrorMatches, `atlas\.hcl env\.schema\.mode at .*atlas\.hcl:6 sets schemas = false and tables = true: .*`)
	c.Assert(stdout, qt.Equals, "")
	c.Assert(atlastest.CompatTableNames(c, filepath.Join(dir, "t.db")), qt.DeepEquals, []string{"orders", "users"})
}
