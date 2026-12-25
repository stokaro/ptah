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

// envIncludeProject scopes the env to the users table of a database that also
// holds orders, which schema.sql leaves undeclared.
const envIncludeProject = `env "local" {
  url     = "sqlite://t.db"
  dev     = "sqlite://dev?mode=memory"
  src     = "file://schema.sql"
  include = ["users"]
}
`

const envIncludeSchema = `CREATE TABLE users (id integer NOT NULL PRIMARY KEY, age integer NULL);
`

// envIncludeNamingNothing is the env of a list built from a variable nothing
// filled, and envIncludeNamesNothing the refusal of it.
const (
	envIncludeNamingNothing = `variable "tables" {
  type    = string
  default = ""
}

env "local" {
  url     = "sqlite://t.db"
  dev     = "sqlite://dev?mode=memory"
  src     = "file://schema.sql"
  include = [var.tables, " , "]
}
`
	envIncludeNamesNothing = `invalid atlas\.hcl env include: every entry is empty, so the list names no object; .*`
)

// envIncludeFixture writes the project and seeds its database, then makes the
// directory the working one.
func envIncludeFixture(t *testing.T, project string) string {
	t.Helper()
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), []byte(project), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "schema.sql"), []byte(envIncludeSchema), 0o600), qt.IsNil)
	atlastest.SeedSQLiteDBAt(t, filepath.Join(dir, "t.db"), "CREATE TABLE users (id integer NOT NULL PRIMARY KEY)")
	atlastest.SeedSQLiteDBAt(t, filepath.Join(dir, "t.db"), "CREATE TABLE orders (id integer NOT NULL PRIMARY KEY)")
	t.Chdir(dir)
	return dir
}

// TestAtlasSchemaApply_EnvInclude_HappyPath applies the project against the
// database and reads it back: the table outside env.include survives, and the
// one inside it gets its column.
func TestAtlasSchemaApply_EnvInclude_HappyPath(t *testing.T) {
	c := qt.New(t)
	envbooltest.Unset(atlascompatpolicy.StrictCompatEnvVar)(t)
	dir := envIncludeFixture(t, envIncludeProject)

	stdout, stderr, err := atlastest.RunCompat("schema", "apply", "--env", "local", "--auto-approve")

	c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
	c.Assert(stdout, qt.Contains, `ADD COLUMN "age"`)
	c.Assert(stdout, qt.Not(qt.Contains), "orders")
	c.Assert(stderr, qt.Not(qt.Contains), "ignored")
	c.Assert(atlastest.CompatTableNames(c, filepath.Join(dir, "t.db")), qt.DeepEquals, []string{"orders", "users"})
}

// TestAtlasSchema_EnvInclude_HappyPath reads each verb that takes --include
// with the env's list in its place. The rows with a flag are the controls: it
// replaces the list, so orders comes back.
func TestAtlasSchema_EnvInclude_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		want    string
		without string
	}{
		{
			name:    "diff",
			args:    []string{"schema", "diff", "--env", "local", "--from", "sqlite://t.db"},
			want:    `ADD COLUMN "age"`,
			without: "orders",
		},
		{
			name:    "dry run",
			args:    []string{"schema", "apply", "--env", "local", "--dry-run"},
			want:    `ADD COLUMN "age"`,
			without: "orders",
		},
		{
			name:    "inspect",
			args:    []string{"schema", "inspect", "--env", "local"},
			want:    `table "users"`,
			without: "orders",
		},
		{
			name:    "clean",
			args:    []string{"schema", "clean", "--env", "local", "--dry-run"},
			want:    `"users"`,
			without: "orders",
		},
		{
			name:    "flag wins on apply",
			args:    []string{"schema", "apply", "--env", "local", "--include", "orders", "--dry-run"},
			want:    `DROP TABLE "orders"`,
			without: `"users"`,
		},
		{
			name:    "flag wins on inspect",
			args:    []string{"schema", "inspect", "--env", "local", "--include", "orders"},
			want:    `table "orders"`,
			without: `table "users"`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			envbooltest.Unset(atlascompatpolicy.StrictCompatEnvVar)(t)
			envIncludeFixture(t, envIncludeProject)

			stdout, stderr, err := atlastest.RunCompat(test.args...)

			c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
			c.Assert(stdout, qt.Contains, test.want)
			c.Assert(stdout, qt.Not(qt.Contains), test.without)
		})
	}
}

// TestAtlasSchema_EnvInclude_FailurePath refuses, before anything is planned,
// the runs that cannot honor the list or cannot read it.
func TestAtlasSchema_EnvInclude_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		project string
		args    []string
		want    string
	}{
		{
			name:    "plan",
			project: envIncludeProject,
			args:    []string{"schema", "plan", "--env", "local", "--save"},
			want:    `atlas schema plan cannot honor the atlas\.hcl env include: .*`,
		},
		{
			name:    "apply a plan file",
			project: envIncludeProject,
			args:    []string{"schema", "apply", "--env", "local", "--plan", "file://p.plan.hcl"},
			want:    `atlas schema apply --plan cannot honor the atlas\.hcl env include: .*`,
		},
		{
			name: "a selector that matches nothing",
			project: `env "local" {
  url     = "sqlite://t.db"
  dev     = "sqlite://dev?mode=memory"
  src     = "file://schema.sql"
  include = ["usres"]
}
`,
			args: []string{"schema", "apply", "--env", "local", "--auto-approve"},
			want: `the atlas\.hcl env include selection matched no objects: "usres"; schema apply would change nothing`,
		},
		{
			name: "a child selector",
			project: `env "local" {
  url     = "sqlite://t.db"
  dev     = "sqlite://dev?mode=memory"
  src     = "file://schema.sql"
  include = ["users[type=column]"]
}
`,
			args: []string{"schema", "apply", "--env", "local", "--auto-approve"},
			want: `invalid atlas\.hcl env include: unsupported Atlas include selector .*`,
		},
		{
			name:    "a list naming nothing on apply",
			project: envIncludeNamingNothing,
			args:    []string{"schema", "apply", "--env", "local", "--auto-approve"},
			want:    envIncludeNamesNothing,
		},
		{
			name:    "a list naming nothing on clean",
			project: envIncludeNamingNothing,
			args:    []string{"schema", "clean", "--env", "local", "--auto-approve"},
			want:    envIncludeNamesNothing,
		},
		{
			name:    "a list naming nothing on diff",
			project: envIncludeNamingNothing,
			args:    []string{"schema", "diff", "--env", "local", "--from", "sqlite://t.db"},
			want:    envIncludeNamesNothing,
		},
		{
			name:    "a list naming nothing on inspect",
			project: envIncludeNamingNothing,
			args:    []string{"schema", "inspect", "--env", "local"},
			want:    envIncludeNamesNothing,
		},
		{
			name:    "a list naming nothing on migrate diff",
			project: envIncludeNamingNothing,
			args: []string{"migrate", "diff", "next", "--env", "local", "--dir", "file://migrations",
				"--to", "file://schema.sql"},
			want: envIncludeNamesNothing,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			envbooltest.Unset(atlascompatpolicy.StrictCompatEnvVar)(t)
			envbooltest.Unset(migrateDiffIncludeVar)(t)
			dir := envIncludeFixture(t, test.project)

			stdout, _, err := atlastest.RunCompat(test.args...)

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(stdout, qt.Equals, "")
			c.Assert(atlastest.CompatTableNames(c, filepath.Join(dir, "t.db")), qt.DeepEquals, []string{"orders", "users"})
		})
	}
}

// TestAtlasMigrateDiff_EnvInclude_HappyPath keeps a table the history created
// outside env.include out of the next migration. The row with the variable is
// the control: it replaces the list, and the table is dropped.
func TestAtlasMigrateDiff_EnvInclude_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		include func(testing.TB)
		dropped []string
	}{
		{name: "env include", include: envbooltest.Unset(migrateDiffIncludeVar), dropped: nil},
		{name: "variable wins", include: envbooltest.Set(migrateDiffIncludeVar, "users,orders"), dropped: []string{"orders"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			envbooltest.Unset(atlascompatpolicy.StrictCompatEnvVar)(t)
			envbooltest.Unset(migrateDiffExcludeVar)(t)
			dir := envIncludeFixture(t, envIncludeProject)
			c.Assert(os.WriteFile(filepath.Join(dir, "history.sql"), []byte(
				"CREATE TABLE users (id integer NOT NULL PRIMARY KEY);\n"+
					"CREATE TABLE orders (id integer NOT NULL PRIMARY KEY);\n"), 0o600), qt.IsNil)
			envbooltest.Unset(migrateDiffIncludeVar)(t)
			_, stderr, err := atlastest.RunCompat("migrate", "diff", "init",
				"--dev-url", "sqlite://dev?mode=memory", "--dir", "file://migrations", "--to", "file://history.sql")
			c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
			test.include(t)

			_, stderr, err = atlastest.RunCompat("migrate", "diff", "next", "--env", "local", "--dir", "file://migrations")

			c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
			c.Assert(generatedNames(c, filepath.Join(dir, "migrations"), droppedTablePattern), qt.DeepEquals, test.dropped)
		})
	}
}
