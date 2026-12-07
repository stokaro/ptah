package generate_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// qualifiedKeySchema declares two tables in one schema, the second with a
// foreign key that names the first with its schema.
func qualifiedKeySchema(c *qt.C) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), "schema.sql")
	content := "CREATE SCHEMA app;\n" +
		"CREATE TABLE app.t (id int PRIMARY KEY);\n" +
		"CREATE TABLE app.u (id int PRIMARY KEY, t_id int REFERENCES app.t (id));\n"
	c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
	return path
}

// TestGenerateCommand_DependencyBannerNamesQualifiedKeys pins the banner for
// tables declared in a schema: each line names the table as schema.table,
// and a foreign key written with the referenced table's schema is listed.
func TestGenerateCommand_DependencyBannerNamesQualifiedKeys(t *testing.T) {
	c := qt.New(t)

	_, stderr, err := renderFixture(c, "--schema-file", qualifiedKeySchema(c), "--dialect", "postgres")

	c.Assert(err, qt.IsNil, qt.Commentf("generate stderr:\n%s", stderr))
	c.Assert(stderr, qt.Contains, "app.t: (no dependencies)\napp.u: depends on [app.t]\n")
	c.Assert(stderr, qt.Contains, "Table Creation Order:\n====================\n1. app.t\n2. app.u\n")
}
