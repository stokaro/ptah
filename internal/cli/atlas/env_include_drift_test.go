package atlas_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/atlas/internal/atlastest"
	"ptah.run/internal/envbool/envbooltest"
)

// envIncludeDriftProject writes a project whose env includes only include and
// declares a drift check, with two migrations, applies the first, and makes the
// directory the working one.
func envIncludeDriftProject(t *testing.T, include, first, second string) string {
	t.Helper()
	c := qt.New(t)
	envbooltest.Unset(atlascompatpolicy.StrictCompatEnvVar)(t)
	dir := t.TempDir()
	write := func(name, content string) {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
	}
	write("atlas.hcl", `env "local" {
  url     = "sqlite://t.db"
  dev     = "sqlite://dev?mode=memory"
  include = [`+include+`]
  migration {
    dir = "file://migrations"
  }
  check "migrate_apply" {
    drift {}
  }
}
`)
	c.Assert(os.Mkdir(filepath.Join(dir, "migrations"), 0o700), qt.IsNil)
	write("migrations/20250101000001_first.sql", first)
	write("migrations/20250101000002_second.sql", second)
	t.Chdir(dir)
	_, stderr, err := atlastest.RunCompat("migrate", "hash", "--env", "local")
	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
	_, stderr, err = atlastest.RunCompat("migrate", "apply", "1", "--env", "local")
	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
	return dir
}

// TestMigrateApplyDriftCheckWithAnEnvIncludeItCannotNarrowBy applies the second
// migration under an include the drift check cannot compare by: one naming a
// table only that migration creates, and one that leaves out a table the
// included one references. Both refused the check, so no pending migration ran
// (stokaro/ptah#7705).
func TestMigrateApplyDriftCheckWithAnEnvIncludeItCannotNarrowBy(t *testing.T) {
	tests := []struct {
		name    string
		include string
		first   string
		second  string
		warning string
	}{
		{
			name:    "a table a pending migration creates",
			include: `"users"`,
			first:   "CREATE TABLE orgs (id integer PRIMARY KEY);\n",
			second:  "CREATE TABLE users (id integer PRIMARY KEY);\n",
			warning: `the atlas.hcl env include selection matched no objects: "users"`,
		},
		{
			name:    "a referenced table left out",
			include: `"users"`,
			first: "CREATE TABLE orgs (id integer PRIMARY KEY);\n" +
				"CREATE TABLE users (id integer PRIMARY KEY, org_id integer REFERENCES orgs (id));\n",
			second:  "ALTER TABLE users ADD COLUMN name text;\n",
			warning: `is not selected`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := envIncludeDriftProject(t, test.include, test.first, test.second)

			_, stderr, err := atlastest.RunCompat("migrate", "apply", "--env", "local")

			c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
			c.Check(stderr, qt.Contains, "Warning: the drift check compared every object: ")
			c.Check(stderr, qt.Contains, test.warning)
			c.Check(atlastest.CompatTableNames(c, filepath.Join(dir, "t.db")), qt.DeepEquals, []string{"atlas_schema_revisions", "orgs", "users"})
		})
	}
}

// TestMigrateApplyDriftCheckKeepsAnEnvInclude holds the check to the include
// where it can narrow by it: a table outside it, built by hand, is not drift.
func TestMigrateApplyDriftCheckKeepsAnEnvInclude(t *testing.T) {
	c := qt.New(t)
	dir := envIncludeDriftProject(t, `"users"`,
		"CREATE TABLE users (id integer PRIMARY KEY);\n", "ALTER TABLE users ADD COLUMN name text;\n")
	atlastest.SeedSQLiteDBAt(t, filepath.Join(dir, "t.db"), "CREATE TABLE scratch (id integer)")

	_, stderr, err := atlastest.RunCompat("migrate", "apply", "--env", "local")

	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
	c.Check(stderr, qt.Not(qt.Contains), "compared every object")
}

// TestMigrateApplyDriftCheckComparesEveryObjectForAnIncludeOfNothing is the
// control: an include that selects nothing does not turn the check off.
func TestMigrateApplyDriftCheckComparesEveryObjectForAnIncludeOfNothing(t *testing.T) {
	c := qt.New(t)
	dir := envIncludeDriftProject(t, `"later"`,
		"CREATE TABLE users (id integer PRIMARY KEY);\n", "ALTER TABLE users ADD COLUMN name text;\n")
	atlastest.SeedSQLiteDBAt(t, filepath.Join(dir, "t.db"), "CREATE TABLE scratch (id integer)")

	_, _, err := atlastest.RunCompat("migrate", "apply", "--env", "local")

	c.Assert(err, qt.ErrorMatches, `(?s)the database schema differs from the schema its 1 applied migration produces.*`)
}
