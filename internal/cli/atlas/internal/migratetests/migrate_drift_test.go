package migratetests_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas/internal/atlastest"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/migrateup"
)

// These tests run `migrate drift` on this surface, which forwards to `ptah
// migrations drift` when PTAH_ATLAS_MIGRATE_DRIFT asks for it. The targets are
// SQLite files a `migrate apply` over the same env migrated, so the report
// reads the Atlas revision table that verb wrote.

const driftVariable = "PTAH_ATLAS_MIGRATE_DRIFT"

// driftProject declares a two-target env, an env without for_each, the same
// env naming no directory, a for_each env of one target, and a two-target env
// whose targets ask for two lock timeouts.
const driftProject = `env "tenants" {
  for_each = toset(["a", "b"])
  url      = "sqlite://${each.value}.db"
  dev      = "sqlite://dev?mode=memory"
  migration {
    dir = "file://migrations"
  }
}

env "local" {
  url = "sqlite://a.db"
  dev = "sqlite://dev?mode=memory"
  migration {
    dir = "file://migrations"
  }
}

env "bare" {
  url = "sqlite://a.db"
  dev = "sqlite://dev?mode=memory"
}

env "single" {
  for_each = toset(["a"])
  url      = "sqlite://${each.value}.db"
  dev      = "sqlite://dev?mode=memory"
  migration {
    dir = "file://migrations"
  }
}

env "timeouts" {
  for_each = toset(["a", "b"])
  url      = "sqlite://${each.value}.db"
  dev      = "sqlite://dev?mode=memory"
  migration {
    dir          = "file://migrations"
    lock_timeout = each.value == "a" ? "1s" : "2s"
  }
}
`

// splitProject declares an env whose two targets each name a directory of
// their own.
const splitProject = `env "split" {
  for_each = toset(["a", "b"])
  url      = "sqlite://${each.value}.db"
  dev      = "sqlite://dev?mode=memory"
  migration {
    dir = "file://migrations-${each.value}"
  }
}
`

// cleanTarget is the report on a target that matches its two applied
// migrations, after the line naming it.
const cleanTarget = `Dialect: sqlite
Revision table: "atlas_schema_revisions"
Current version: 20240102000000
Expected schema: replayed on the shadow database
Pending migrations: 0

No drift: the database matches the schema its 2 applied migrations produce.
`

// driftedTarget is the report on a target that holds a table its migrations
// do not create.
const driftedTarget = `Dialect: sqlite
Revision table: "atlas_schema_revisions"
Current version: 20240102000000
Expected schema: replayed on the shadow database
Pending migrations: 0

Drift: the database differs from the schema its 2 applied migrations produce:
  - extra table extra

Statements that would bring the database back to its history (review them; nothing ran):
DROP TABLE "extra";
`

const oneDatabaseForEveryTarget = `--url or PTAH_URL sets one database for every target, and env "tenants" names 2 targets ` +
	`with a url each; leave both unset to report each target`

// twoTargets is the report on a.db and b.db of the env "tenants", both clean.
const twoTargets = `Instance 1 of env "tenants": sqlite://a.db
` + cleanTarget + `
Instance 2 of env "tenants": sqlite://b.db
` + cleanTarget + `
Summary: 2 targets: 2 without drift, 0 with drift, 0 not compared.
`

// writeDriftProject writes driftProject into projectDir with a hashed
// migration directory beside it, migrates a.db and b.db in the working
// directory through the env "tenants", and returns the path of the project
// file.
func writeDriftProject(c *qt.C, projectDir string) string {
	c.Helper()
	dir := filepath.Join(projectDir, "migrations")
	c.Assert(os.MkdirAll(dir, 0o755), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "20240101000000_one.sql"),
		[]byte("CREATE TABLE t1 (id integer PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "20240102000000_two.sql"),
		[]byte("CREATE TABLE t2 (id integer PRIMARY KEY);\n"), 0o600), qt.IsNil)
	_, stderr, err := atlastest.RunCompatStreams(c, "migrate", "hash", "--dir", "file://"+filepath.ToSlash(dir))
	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	project := filepath.Join(projectDir, "atlas.hcl")
	c.Assert(os.WriteFile(project, []byte(driftProject), 0o600), qt.IsNil)
	config := "file://" + filepath.ToSlash(project)
	_, stderr, err = atlastest.RunCompatStreams(c, "migrate", "apply", "-c", config, "--env", "tenants")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	return config
}

// enterDriftProject moves the test into a fresh directory holding the project
// and returns the project file's address.
func enterDriftProject(c *qt.C) string {
	c.Helper()
	root := c.TempDir()
	c.Chdir(root)
	return writeDriftProject(c, root)
}

// writeMigrations writes files into a new directory dir and hashes it.
func writeMigrations(c *qt.C, dir string, files map[string]string) {
	c.Helper()
	c.Assert(os.MkdirAll(dir, 0o755), qt.IsNil)
	for name, body := range files {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
	}
	_, stderr, err := atlastest.RunCompatStreams(c, "migrate", "hash", "--dir", "file://"+filepath.ToSlash(dir))
	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
}

// enterSplitProject moves the test into a fresh directory, writes
// splitProject into a project directory below it with migrations-a holding
// two migrations and migrations-b one, migrates a.db and b.db in the working
// directory through the env "split", and returns the project file's address.
func enterSplitProject(c *qt.C) string {
	c.Helper()
	root := c.TempDir()
	c.Chdir(root)
	projectDir := filepath.Join(root, "project")
	one := map[string]string{"20240101000000_one.sql": "CREATE TABLE t1 (id integer PRIMARY KEY);\n"}
	writeMigrations(c, filepath.Join(projectDir, "migrations-a"), map[string]string{
		"20240101000000_one.sql": one["20240101000000_one.sql"],
		"20240102000000_two.sql": "CREATE TABLE t2 (id integer PRIMARY KEY);\n",
	})
	writeMigrations(c, filepath.Join(projectDir, "migrations-b"), one)
	project := filepath.Join(projectDir, "atlas.hcl")
	c.Assert(os.WriteFile(project, []byte(splitProject), 0o600), qt.IsNil)
	config := "file://" + filepath.ToSlash(project)
	_, stderr, err := atlastest.RunCompatStreams(c, "migrate", "apply", "-c", config, "--env", "split")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	return config
}

func TestCompatMigrateDrift_HappyPathReportsEveryTargetOfAnEnv(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterDriftProject(c)

	stdout, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "tenants")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stdout, qt.Equals, twoTargets)
	c.Assert(stderr, qt.Equals, "")
}

// Each target reads the directory its own instance names, against the
// project file's directory, and b.db reports the one migration its directory
// holds. Read against migrations-a, it would report a pending migration.
func TestCompatMigrateDrift_HappyPathReadsTheDirectoryEachTargetNames(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterSplitProject(c)

	stdout, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "split")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stdout, qt.Equals, `Instance 1 of env "split": sqlite://a.db
`+cleanTarget+`
Instance 2 of env "split": sqlite://b.db
Dialect: sqlite
Revision table: "atlas_schema_revisions"
Current version: 20240101000000
Expected schema: replayed on the shadow database
Pending migrations: 0

No drift: the database matches the schema its 1 applied migration produces.

Summary: 2 targets: 2 without drift, 0 with drift, 0 not compared.
`)
	c.Assert(stderr, qt.Equals, "")
}

// --dir names one directory, which every target reads in place of its own.
func TestCompatMigrateDrift_HappyPathReadsTheDirectoryOfTheFlagForEveryTarget(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterSplitProject(c)

	stdout, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "split",
		"--dir", "file://project/migrations-a")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(strings.Count(stdout, "Pending migrations: 0\n"), qt.Equals, 1)
	c.Assert(stdout, qt.Contains, `Instance 2 of env "split": sqlite://b.db
Dialect: sqlite
Revision table: "atlas_schema_revisions"
Current version: 20240101000000
Expected schema: replayed on the shadow database
Pending migrations: 1
`)
}

// The report reads the database and the history out of what this surface
// forwards. A variable of a native flag this surface refuses changes nothing:
// PTAH_JSON would print the native document, and the others would point every
// target at one dev database, directory or revision table. The project sits
// below the working directory, so a directory read against the working
// directory is not found.
func TestCompatMigrateDrift_HappyPathReadsNoNativeVariable(t *testing.T) {
	variables := []struct {
		name, value string
	}{
		{name: "PTAH_JSON", value: "1"},
		{name: "PTAH_SHADOW_DB", value: "sqlite:///nonexistent/dev.db"},
		{name: "PTAH_MIGRATIONS_DIR", value: "nonexistent"},
		{name: "PTAH_MIGRATIONS_TABLE", value: "other_revisions"},
		{name: "PTAH_REVISION_FORMAT", value: "ptah"},
	}
	for _, variable := range variables {
		t.Run(variable.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv(driftVariable, "1")
			root := c.TempDir()
			c.Chdir(root)
			config := writeDriftProject(c, filepath.Join(root, "project"))
			c.Setenv(variable.name, variable.value)

			stdout, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "tenants")

			c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
			c.Assert(stdout, qt.Equals, twoTargets)
		})
	}
}

// An env that names no directory reads the documented default, file://migrations,
// even with PTAH_MIGRATIONS_DIR set: the target reads no variable of its own,
// so the variable must not hold the default back either.
func TestCompatMigrateDrift_HappyPathReadsTheDefaultDirectoryBesideTheNativeVariable(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterDriftProject(c)
	c.Setenv("PTAH_MIGRATIONS_DIR", "nonexistent")

	stdout, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "bare")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stdout, qt.Equals, cleanTarget)
}

// A setting the report refuses is refused only in the env the run selects:
// another env's is that env's business.
func TestCompatMigrateDrift_HappyPathLeavesTheSettingsOfAnotherEnvAlone(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	enterDriftProject(c)
	c.Assert(os.WriteFile("settings.hcl", []byte(`env "local" {
  url = "sqlite://a.db"
  dev = "sqlite://dev?mode=memory"
  migration {
    dir = "file://migrations"
  }
}

env "other" {
  url = "sqlite://b.db"
  migration {
    skip_lock = true
  }
}
`), 0o600), qt.IsNil)

	stdout, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", "file://settings.hcl", "--env", "local")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stdout, qt.Equals, cleanTarget)
}

// The migration directory of a project file elsewhere is read against that
// file's directory, as a `migrate apply` over the same env reads it. The
// working directory holds no migrations.
func TestCompatMigrateDrift_HappyPathReadsTheDirectoryBesideTheProjectFile(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	root := c.TempDir()
	c.Chdir(root)
	config := writeDriftProject(c, filepath.Join(root, "project"))

	stdout, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "tenants")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stdout, qt.Equals, `Instance 1 of env "tenants": sqlite://a.db
`+cleanTarget+`
Instance 2 of env "tenants": sqlite://b.db
`+cleanTarget+`
Summary: 2 targets: 2 without drift, 0 with drift, 0 not compared.
`)
	_, err = os.Stat(filepath.Join(root, "migrations"))
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
}

func TestCompatMigrateDrift_EmptyHistoryAdvice(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	c.Chdir(c.TempDir())
	writeMigrations(c, "migrations", map[string]string{"20240101000000_a.sql": "CREATE TABLE a(id INTEGER PRIMARY KEY);\n"})
	atlastest.SqliteExec(c, "plain.db", "CREATE TABLE extra(id integer)")
	var setup bytes.Buffer
	up := migrateup.NewMigrateUpCommand()
	up.SetOut(&setup)
	up.SetErr(&setup)
	up.SetArgs([]string{"--db-url", "sqlite://native.db", "--migrations-dir", "migrations", "--dir-format", "atlas", "--revision-format", "ptah"})
	c.Assert(up.Execute(), qt.IsNil, qt.Commentf("%s", setup.String()))
	for _, test := range []struct{ name, want string }{
		{"plain", "--revisions-schema"}, {"native", "ptah migrations drift --revision-format ptah"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			stdout, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "--dir", "file://migrations", "--url", "sqlite://"+test.name+".db", "--dev-url", "sqlite://dev?mode=memory")
			c.Assert(err, qt.IsNotNil, qt.Commentf("%s", stderr))
			c.Assert(stdout, qt.Contains, test.want, qt.Commentf("%s", stderr))
			c.Assert(stdout, qt.Not(qt.Contains), "--migrations-schema")
			c.Assert(stdout, qt.Not(qt.Contains), "--migrations-table")
		})
	}
}

// --url over an env without for_each is the one database the run reads, so
// it is not refused. The env's own url names the drifted database.
func TestCompatMigrateDrift_HappyPathTakesAURLFlagForOneEnv(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterDriftProject(c)
	atlastest.SqliteExec(c, "a.db", "CREATE TABLE extra (id integer)")

	stdout, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "local",
		"--url", "sqlite://b.db")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stdout, qt.Equals, cleanTarget)
}

// PTAH_URL reaches a run over an env without for_each, as --url does.
func TestCompatMigrateDrift_HappyPathTakesAURLVariableForOneEnv(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterDriftProject(c)
	atlastest.SqliteExec(c, "a.db", "CREATE TABLE extra (id integer)")
	c.Setenv("PTAH_URL", "sqlite://b.db")

	stdout, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "local")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stdout, qt.Equals, cleanTarget)
}

// --no-cache asks for an expected state computed again, which every run
// computes, so the run is the one without it.
func TestCompatMigrateDrift_HappyPathTakesNoCache(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterDriftProject(c)

	stdout, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "local", "--no-cache")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stdout, qt.Equals, cleanTarget)
}

// Unset or false, the variable leaves `migrate drift` the group help the
// community binary prints, and a flag after it is refused as it refuses one.
// Without the variable, every spelling of `migrate drift` answers as the same
// spelling with a word the group does not register: the tree without the
// verb, which is what the community binary answers.
func TestCompatMigrateDrift_HappyPathAnswersAsAnUnregisteredWordWithoutTheVariable(t *testing.T) {
	spellings := []struct {
		name          string
		before, after []string
	}{
		{name: "the word alone", before: []string{"migrate"}},
		{name: "an Atlas drift flag", before: []string{"migrate"}, after: []string{"--url", "sqlite://a.db"}},
		{name: "a help flag", before: []string{"migrate"}, after: []string{"--help"}},
		{name: "a short help flag", before: []string{"migrate"}, after: []string{"-h"}},
		{name: "the help command", before: []string{"help", "migrate"}},
		{name: "more words", before: []string{"migrate"}, after: []string{"extra", "words"}},
		{name: "a group flag", before: []string{"migrate"}, after: []string{"--env", "nope"}},
		{name: "flag completion", before: []string{"__complete", "migrate"}, after: []string{"--e"}},
	}
	// set is what the variable is set to, in order; an unset variable sets
	// nothing.
	values := []struct {
		name string
		set  []string
	}{
		{name: "unset"},
		{name: "false", set: []string{"false"}},
		{name: "zero", set: []string{"0"}},
	}
	for _, value := range values {
		for _, spelling := range spellings {
			t.Run(value.name+"/"+spelling.name, func(t *testing.T) {
				c := qt.New(t)
				c.Setenv(driftVariable, "")
				c.Assert(os.Unsetenv(driftVariable), qt.IsNil)
				for _, set := range value.set {
					c.Setenv(driftVariable, set)
				}
				c.Chdir(c.TempDir())
				word := append(append(slices.Clone(spelling.before), "unregistered"), spelling.after...)
				drift := append(append(slices.Clone(spelling.before), "drift"), spelling.after...)
				wantOut, wantErrOut, wantErr := atlastest.RunCompatStreams(c, word...)

				gotOut, gotErrOut, gotErr := atlastest.RunCompatStreams(c, drift...)

				c.Assert(gotOut, qt.Equals, wantOut)
				c.Assert(gotErrOut, qt.Equals, wantErrOut)
				c.Assert(fmt.Sprint(gotErr), qt.Equals, fmt.Sprint(wantErr))
				c.Assert(exitcode.Code(gotErr, 0), qt.Equals, exitcode.Code(wantErr, 0))
			})
		}
	}
}

// Unset is the default, and the group help lists no drift verb.
func TestCompatMigrateDrift_HappyPathPrintsTheGroupHelpWithTheVariableUnset(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "")
	c.Assert(os.Unsetenv(driftVariable), qt.IsNil)
	want, _, wantErr := atlastest.RunCompatStreams(c, "migrate")
	_, _, wantFlagErr := atlastest.RunCompatStreams(c, "migrate", "--url", "sqlite://a.db")

	got, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift")
	_, _, flagErr := atlastest.RunCompatStreams(c, "migrate", "drift", "--url", "sqlite://a.db")

	c.Assert(wantErr, qt.IsNil)
	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.Equals, want)
	c.Assert(got, qt.Not(qt.Contains), "drift")
	c.Assert(stderr, qt.Equals, "")
	c.Assert(flagErr, qt.ErrorMatches, "unknown flag: --url")
	c.Assert(flagErr.Error(), qt.Equals, wantFlagErr.Error())
}

// With the variable, the help command prints the verb's own help.
func TestCompatMigrateDrift_HappyPathPrintsTheVerbHelpWithTheVariable(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")

	viaCommand, _, commandErr := atlastest.RunCompatStreams(c, "help", "migrate", "drift")
	viaFlag, _, flagErr := atlastest.RunCompatStreams(c, "migrate", "drift", "--help")

	c.Assert(commandErr, qt.IsNil)
	c.Assert(flagErr, qt.IsNil)
	c.Assert(viaCommand, qt.Contains, "Forwards to `ptah migrations drift`.")
	c.Assert(viaCommand, qt.Contains, "  atlas migrate drift [flags]\n")
	c.Assert(viaFlag, qt.Equals, viaCommand)
}

// The directory data.template_dir renders is the one every target reads: the
// adapter hands the rendered directory to the native report, which finds no
// such directory on disk. Neither database ran a migration, so both report the
// two the directory holds as pending.
func TestCompatMigrateDrift_HappyPathReadsATemplateDirectoryForEveryTarget(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	root := c.TempDir()
	c.Chdir(root)
	templates := filepath.Join(root, "templates")
	c.Assert(os.Mkdir(templates, 0o755), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(templates, "20240101000000_one.sql"),
		[]byte("CREATE TABLE t1 (id integer PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(templates, "20240102000000_two.sql"),
		[]byte("CREATE TABLE t2 (id integer PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "atlas.hcl"), []byte(`data "template_dir" "migrations" {
  path = "templates"
  vars = {}
}

env "tenants" {
  for_each = toset(["a", "b"])
  url      = "sqlite://${each.value}.db"
  dev      = "sqlite://dev?mode=memory"
  migration {
    dir = data.template_dir.migrations.url
  }
}
`), 0o600), qt.IsNil)

	stdout, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "--env", "tenants")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(strings.Count(stdout, "Pending migrations: 2\n"), qt.Equals, 2)
	c.Assert(stdout, qt.Contains, "Summary: 2 targets: 2 without drift, 0 with drift, 0 not compared.\n")
}

// A drifted target exits 1 beside a clean one, and both are reported.
func TestCompatMigrateDrift_FailurePathReportsADriftedTarget(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterDriftProject(c)
	atlastest.SqliteExec(c, "b.db", "CREATE TABLE extra (id integer)")

	stdout, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "tenants")

	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)
	c.Assert(err, qt.ErrorMatches, "1 of 2 targets differ from the schema their applied migrations produce")
	c.Assert(stdout, qt.Equals, `Instance 1 of env "tenants": sqlite://a.db
`+cleanTarget+`
Instance 2 of env "tenants": sqlite://b.db
`+driftedTarget+`
Summary: 2 targets: 1 without drift, 1 with drift, 0 not compared.
`)
	c.Assert(stderr, qt.Equals, "")
}

// PTAH_DB_URL is the native verb's variable, and this surface reads the
// database out of --url or PTAH_URL. Over an env with for_each the variable
// does not replace the url of every target: the drifted target is reported.
func TestCompatMigrateDrift_FailurePathReportsEachTargetBesideTheNativeVariable(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterDriftProject(c)
	atlastest.SqliteExec(c, "b.db", "CREATE TABLE extra (id integer)")
	c.Setenv("PTAH_DB_URL", "sqlite://a.db")

	stdout, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "tenants")

	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)
	c.Assert(stdout, qt.Contains, `Instance 2 of env "tenants": sqlite://b.db
`+driftedTarget)
	c.Assert(stderr, qt.Equals, "")
}

func TestCompatMigrateDrift_FailurePathRefusesAURLFlagOverTargets(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterDriftProject(c)
	atlastest.SqliteExec(c, "b.db", "CREATE TABLE extra (id integer)")

	stdout, _, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "tenants",
		"--url", "sqlite://a.db")

	c.Assert(err, qt.ErrorMatches, oneDatabaseForEveryTarget)
	c.Assert(stdout, qt.Equals, "")
}

func TestCompatMigrateDrift_FailurePathRefusesAURLVariableOverTargets(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterDriftProject(c)
	atlastest.SqliteExec(c, "b.db", "CREATE TABLE extra (id integer)")
	c.Setenv("PTAH_URL", "sqlite://a.db")

	stdout, _, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "tenants")

	c.Assert(err, qt.ErrorMatches, oneDatabaseForEveryTarget)
	c.Assert(stdout, qt.Equals, "")
}

// One --lock-timeout is forwarded for every target, so targets that ask for
// two are refused rather than each given the first one's.
func TestCompatMigrateDrift_FailurePathRefusesTargetsThatDisagreeOnALockTimeout(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterDriftProject(c)

	stdout, _, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "timeouts")

	c.Assert(err, qt.ErrorMatches, `the targets of env "timeouts" do not agree on --lock-timeout, which this surface `+
		`forwards once for every target; give them one value or pass --lock-timeout`)
	c.Assert(stdout, qt.Equals, "")
}

// A for_each env of one element is a list of targets too, and the refusal
// names the one.
func TestCompatMigrateDrift_FailurePathRefusesAURLFlagOverOneInstance(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterDriftProject(c)

	stdout, _, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "single",
		"--url", "sqlite://b.db")

	c.Assert(err, qt.ErrorMatches, `--url or PTAH_URL sets one database for the target, and env "single" names `+
		`one target with a url of its own; leave both unset to report that target`)
	c.Assert(stdout, qt.Equals, "")
}

// An empty --url names no database, and is refused as set.
func TestCompatMigrateDrift_FailurePathRefusesAnEmptyURLOverTargets(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterDriftProject(c)

	stdout, _, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "tenants", "--url", "")

	c.Assert(err, qt.ErrorMatches, `--url or PTAH_URL is set, though empty, and env "tenants" names 2 targets `+
		`with a url each; leave both unset to report each target`)
	c.Assert(stdout, qt.Equals, "")
}

// The settings the Atlas drift documentation gives an effect, and this
// surface does not carry out, are refused where the project file sets them,
// as the flags asking for the same are.
func TestCompatMigrateDrift_FailurePathRefusesASettingItDoesNotCarryOut(t *testing.T) {
	settings := []struct {
		name, body, wantErr string
	}{
		{
			name:    "migration.skip_lock",
			body:    "migration {\n    dir       = \"file://migrations\"\n    skip_lock = true\n  }",
			wantErr: "atlas migrate drift refuses migration.skip_lock = true: the report reads the revision table under the migration lock, so that a migration being applied is not reported as drift",
		},
	}
	for _, setting := range settings {
		t.Run(setting.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv(driftVariable, "1")
			enterDriftProject(c)
			c.Assert(os.WriteFile("settings.hcl", []byte("env \"local\" {\n  url = \"sqlite://a.db\"\n"+
				"  dev = \"sqlite://dev?mode=memory\"\n  "+setting.body+"\n}\n"), 0o600), qt.IsNil)

			stdout, _, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", "file://settings.hcl",
				"--env", "local")

			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(setting.wantErr))
			c.Assert(stdout, qt.Equals, "")
		})
	}
}

// writeDriftSettings writes settings.hcl, an env "local" over a.db whose
// migration block holds migration, and returns its address.
func writeDriftSettings(c *qt.C, migration string) string {
	c.Helper()
	c.Assert(os.WriteFile("settings.hcl", []byte("env \"local\" {\n  url = \"sqlite://a.db\"\n"+
		"  dev = \"sqlite://dev?mode=memory\"\n  migration {\n    dir = \"file://migrations\"\n"+
		migration+"  }\n}\n"), 0o600), qt.IsNil)
	return "file://settings.hcl"
}

// A flag takes precedence over the setting of the same meaning, as an Atlas
// flag overrides an env attribute: the setting is not refused, and the flag's
// value is what runs. The setting names no table here and the flag names the
// table that drifted, so the report is clean.
func TestCompatMigrateDrift_HappyPathRunsTheFlagOverTheSetting(t *testing.T) {
	settings := []struct {
		name, migration string
		args            []string
		env             map[string]string
	}{
		{
			name:      "exclude",
			migration: "    exclude = [\"nothing\"]\n",
			args:      []string{"--exclude", "extra"},
		},
		{
			name:      "the variable of exclude",
			migration: "    exclude = [\"nothing\"]\n",
			env:       map[string]string{"PTAH_EXCLUDE": "extra"},
		},
		{
			name:      "lock_name",
			migration: "    lock_name = \"custom\"\n",
			args:      []string{"--exclude", "extra", "--lock-name", "other"},
		},
	}
	for _, setting := range settings {
		t.Run(setting.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv(driftVariable, "1")
			for name, value := range setting.env {
				c.Setenv(name, value)
			}
			enterDriftProject(c)
			atlastest.SqliteExec(c, "a.db", "CREATE TABLE extra (id integer)")
			config := writeDriftSettings(c, setting.migration)

			stdout, stderr, err := atlastest.RunCompatStreams(c,
				append([]string{"migrate", "drift", "-c", config, "--env", "local"}, setting.args...)...)

			c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
			c.Assert(stdout, qt.Equals, cleanTarget)
		})
	}
}

// The setting is not what runs beside the flag: it names the table that
// drifted, the flag names none, and the drift is reported.
func TestCompatMigrateDrift_FailurePathReportsWhatOnlyTheSettingExcludes(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	enterDriftProject(c)
	atlastest.SqliteExec(c, "a.db", "CREATE TABLE extra (id integer)")
	config := writeDriftSettings(c, "    exclude = [\"extra\"]\n")

	stdout, _, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "local",
		"--exclude", "nothing")

	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)
	c.Assert(stdout, qt.Equals, driftedTarget)
}

// skip_lock = false asks for the lock the report takes anyway, so it is not
// refused.
func TestCompatMigrateDrift_HappyPathAcceptsASkipLockOfFalse(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	enterDriftProject(c)
	config := writeDriftSettings(c, "    skip_lock = false\n")

	stdout, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "local")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stdout, qt.Equals, cleanTarget)
	// The run takes the lock the setting asks for, so the warning that a
	// tolerated attribute has no effect does not name it.
	c.Assert(stderr, qt.Not(qt.Contains), "skip_lock")
}

// --skip-lock=false and PTAH_SKIP_LOCK=false ask for the lock the report
// takes anyway, as skip_lock = false does, so the run is the one without them.
func TestCompatMigrateDrift_HappyPathAcceptsASkipLockFlagOfFalse(t *testing.T) {
	tests := []struct {
		name string
		args []string
		env  map[string]string
	}{
		{name: "the flag", args: []string{"--skip-lock=false"}},
		{name: "the variable", env: map[string]string{"PTAH_SKIP_LOCK": "false"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv(driftVariable, "1")
			for name, value := range test.env {
				c.Setenv(name, value)
			}
			config := enterDriftProject(c)

			stdout, stderr, err := atlastest.RunCompatStreams(c,
				append([]string{"migrate", "drift", "-c", config, "--env", "local"}, test.args...)...)

			c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
			c.Assert(stdout, qt.Equals, cleanTarget)
			c.Assert(stderr, qt.Equals, "")
		})
	}
}

// A skip_lock the targets of an env disagree on asks one of them to skip the
// lock, and is refused.
func TestCompatMigrateDrift_FailurePathRefusesASkipLockTheTargetsDisagreeOn(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	enterDriftProject(c)
	c.Assert(os.WriteFile("settings.hcl", []byte(`env "tenants" {
  for_each = toset(["a", "b"])
  url      = "sqlite://${each.value}.db"
  dev      = "sqlite://dev?mode=memory"
  migration {
    dir       = "file://migrations"
    skip_lock = each.value == "b"
  }
}
`), 0o600), qt.IsNil)

	stdout, _, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", "file://settings.hcl", "--env", "tenants")

	c.Assert(err, qt.ErrorMatches, "atlas migrate drift refuses migration.skip_lock = true: .*")
	c.Assert(stdout, qt.Equals, "")
}

func TestCompatMigrateDrift_FailurePathRefusesWhatItDoesNotImplement(t *testing.T) {
	skipLocks := []struct {
		name string
		args []string
		env  map[string]string
	}{
		{name: "skip-lock", args: []string{"--skip-lock"}},
		{name: "skip-lock=true", args: []string{"--skip-lock=true"}},
		{name: "PTAH_SKIP_LOCK=true", env: map[string]string{"PTAH_SKIP_LOCK": "true"}},
	}
	for _, skipLock := range skipLocks {
		t.Run(skipLock.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv(driftVariable, "1")
			for name, value := range skipLock.env {
				c.Setenv(name, value)
			}
			config := enterDriftProject(c)

			stdout, _, err := atlastest.RunCompatStreams(c,
				append([]string{"migrate", "drift", "-c", config, "--env", "local"}, skipLock.args...)...)

			c.Assert(err, qt.ErrorMatches, `atlas migrate drift accepts --skip-lock, but Ptah does not implement its `+
				`behavior: the report reads the revision table under the migration lock, so that a migration being `+
				`applied is not reported as drift`)
			c.Assert(stdout, qt.Equals, "")
		})
	}
	t.Run("a no-cache value that is not a boolean", func(t *testing.T) {
		c := qt.New(t)
		c.Setenv(driftVariable, "1")
		config := enterDriftProject(c)

		stdout, _, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "local",
			"--no-cache=maybe")

		c.Assert(err, qt.ErrorMatches, `invalid argument "maybe" for "--no-cache" flag: .*`)
		c.Assert(stdout, qt.Equals, "")
	})
	t.Run("a flag of the native command", func(t *testing.T) {
		c := qt.New(t)
		c.Setenv(driftVariable, "1")
		config := enterDriftProject(c)

		stdout, _, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "local", "--shadow-db=sqlite://shadow.db")

		c.Assert(err, qt.ErrorMatches, `atlas migrate drift does not accept native Ptah flag --shadow-db`)
		c.Assert(stdout, qt.Equals, "")
	})
}

// A value that is not a boolean fails `migrate drift` and leaves the verbs
// that do not read the variable alone.
func TestCompatMigrateDrift_FailurePathRefusesAMalformedVariable(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "yes")
	root := c.TempDir()
	c.Chdir(root)

	stdout, _, err := atlastest.RunCompatStreams(c, "migrate", "drift", "--url", "sqlite://a.db")
	helpOut, _, helpErr := atlastest.RunCompatStreams(c, "help", "migrate", "drift")
	flagOut, _, flagErr := atlastest.RunCompatStreams(c, "migrate", "drift", "--help")
	_, hashStderr, hashErr := atlastest.RunCompatStreams(c, "migrate", "hash", "--dir", "file://"+filepath.ToSlash(root))

	c.Assert(err, qt.ErrorMatches, `invalid boolean value "yes" for PTAH_ATLAS_MIGRATE_DRIFT`)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)
	c.Assert(stdout, qt.Equals, "")
	c.Assert(helpErr, qt.ErrorMatches, `invalid boolean value "yes" for PTAH_ATLAS_MIGRATE_DRIFT`)
	c.Assert(helpOut, qt.Equals, "")
	c.Assert(flagErr, qt.ErrorMatches, `invalid boolean value "yes" for PTAH_ATLAS_MIGRATE_DRIFT`)
	c.Assert(flagOut, qt.Equals, "")
	c.Assert(hashErr, qt.IsNil, qt.Commentf("%s", hashStderr))
}

// A blank lock name, on the command line or in PTAH_LOCK_NAME, is refused
// before the report runs, even beside a migration.lock_name the flag would
// take precedence over. Read as unset it would take the default lock, and a
// runner holding the named one would not exclude this report.
func TestCompatMigrateDrift_FailurePathRefusesABlankLockName(t *testing.T) {
	tests := []struct {
		name, migration string
		args            []string
		env             map[string]string
		wantErr         string
	}{
		{
			name:    "the flag",
			args:    []string{"--lock-name", " "},
			wantErr: `--lock-name must not be empty`,
		},
		{
			name:      "the variable beside the setting",
			migration: "    lock_name = \"custom\"\n",
			env:       map[string]string{"PTAH_LOCK_NAME": ""},
			wantErr:   `PTAH_LOCK_NAME is set but empty.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv(driftVariable, "1")
			enterDriftProject(c)
			config := writeDriftSettings(c, test.migration)
			for name, value := range test.env {
				c.Setenv(name, value)
			}

			stdout, _, err := atlastest.RunCompatStreams(c,
				append([]string{"migrate", "drift", "-c", config, "--env", "local"}, test.args...)...)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(stdout, qt.Equals, "")
		})
	}
}

// SQLite takes no advisory lock, so a lock name given on this surface names
// nothing there, and the report says so on standard error, as `migrate apply`
// does, rather than let the name read as a wait it did not make. The native
// verb refuses the name on SQLite instead; this surface accepts it, as
// `migrate apply` does. Without a lock name the report writes nothing there
// (TestCompatMigrateDrift_HappyPathReportsEveryTargetOfAnEnv), and on an
// engine that takes the lock it writes no note either
// (integration/migrationsdrift).
func TestCompatMigrateDrift_HappyPathNotesALockNameTheEngineDoesNotTake(t *testing.T) {
	tests := []struct {
		name string
		args []string
		env  map[string]string
	}{
		{name: "the flag", args: []string{"--lock-name", "drift_named"}},
		{name: "the variable", env: map[string]string{"PTAH_LOCK_NAME": "drift_named"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv(driftVariable, "1")
			for name, value := range test.env {
				c.Setenv(name, value)
			}
			config := enterDriftProject(c)

			stdout, stderr, err := atlastest.RunCompatStreams(c,
				append([]string{"migrate", "drift", "-c", config, "--env", "local"}, test.args...)...)

			c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
			c.Assert(stdout, qt.Equals, cleanTarget)
			c.Assert(stderr, qt.Equals, `note: migration locking is not supported for dialect "sqlite"; `+
				`the advisory lock "drift_named" is not acquired and the report runs without a database lock`+"\n")
		})
	}
}

func TestCompatMigrateDriftReportsJSONPerTarget(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterDriftProject(c)
	atlastest.SqliteExec(c, "b.db", "CREATE TABLE extra (id integer)")
	args := []string{"migrate", "drift", "-c", config, "--env", "tenants", "--format", "{{ json . }}"}
	stdout, stderr, err := atlastest.RunCompatStreams(c, args...)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1, qt.Commentf("%s", stderr))
	type result struct {
		URL, Dir, Mode, Version, Fingerprint, Error string
		Drifted                                     bool
		Summary                                     struct {
			Total, Extra int
			Types        map[string]int
		}
		Changes []struct {
			Type, Kind, Object string
			Cmds               []string
		}
	}
	var first, second result
	reader := json.NewDecoder(strings.NewReader(stdout))
	c.Assert(reader.Decode(&first), qt.IsNil)
	c.Assert(reader.Decode(&second), qt.IsNil)
	c.Assert(reader.More(), qt.IsFalse)
	c.Assert(first.URL, qt.Equals, "sqlite://a.db")
	c.Assert(first.Mode, qt.Equals, "local")
	c.Assert(first.Version, qt.Equals, "20240102000000")
	c.Assert(first.Drifted, qt.IsFalse)
	c.Assert(second.URL, qt.Equals, "sqlite://b.db")
	c.Assert(second.Drifted, qt.IsTrue)
	c.Assert(second.Summary.Total, qt.Equals, 1)
	c.Assert(second.Summary.Extra, qt.Equals, 1)
	c.Assert(second.Summary.Types["table"], qt.Equals, 1)
	c.Assert(second.Changes, qt.HasLen, 1)
	c.Assert(second.Changes[0].Object, qt.Equals, "extra")
	c.Assert(second.Changes[0].Kind, qt.Equals, "extra")
	c.Assert(second.Changes[0].Cmds, qt.HasLen, 1)
	c.Assert(second.Changes[0].Cmds[0], qt.Contains, "DROP TABLE")
	c.Assert(second.Fingerprint, qt.HasLen, 64)
	repeat, _, err := atlastest.RunCompatStreams(c, args...)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)
	c.Assert(repeat, qt.Equals, stdout)
	atlastest.SqliteExec(c, "b.db", "CREATE TABLE another (id integer)")
	changed, _, err := atlastest.RunCompatStreams(c, args...)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)
	c.Assert(changed, qt.Not(qt.Contains), second.Fingerprint)
	c.Assert(changed, qt.Contains, `"Extra":2`)
}

func TestCompatMigrateDriftReadsProjectTemplate(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	enterDriftProject(c)
	c.Assert(os.WriteFile("format.hcl", []byte(`env "local" {
 url = "sqlite://a.db"
 dev = "sqlite://dev?mode=memory"
 migration {
 dir = "file://migrations"
 }
 format {
 migrate {
 drift = "{{ .Version }} {{ .Drifted }}"
 }
 }
}
`), 0o600), qt.IsNil)
	args := []string{"migrate", "drift", "-c", "file://format.hcl", "--env", "local"}
	out, stderr, err := atlastest.RunCompatStreams(c, args...)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	c.Assert(out, qt.Equals, "20240102000000 false\n")
	out, _, err = atlastest.RunCompatStreams(c, append(args, "--format", "{{ .Pending }}")...)
	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Equals, "0\n")
}

func TestCompatMigrateDriftMissingDevURL(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	enterDriftProject(c)
	args := []string{"migrate", "drift", "--url", "sqlite://a.db", "--dir", "file://migrations"}
	_, _, err := atlastest.RunCompatStreams(c, args...)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(err.Error(), qt.Contains, "--dev-url is required")
	out, _, err := atlastest.RunCompatStreams(c, append(args, "--format", "{{ json . }}")...)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1)
	c.Assert(out, qt.Contains, "--dev-url is required")
	c.Assert(out, qt.Not(qt.Contains), "--shadow-db")
}

func TestCompatMigrateDriftKeepsReportsBesideAFailedTarget(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	enterDriftProject(c)
	template := strings.Replace(driftProject, `dev      = "sqlite://dev?mode=memory"`, `dev      = each.value == "a" ? "sqlite://dev?mode=memory" : "unknown://db"`, 1)
	c.Assert(os.WriteFile("failed.hcl", []byte(template), 0o600), qt.IsNil)
	out, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", "file://failed.hcl", "--env", "tenants", "--format", "{{ json . }}")
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1, qt.Commentf("%s", stderr))
	reader := json.NewDecoder(strings.NewReader(out))
	var a, b struct{ URL, Error string }
	c.Assert(reader.Decode(&a), qt.IsNil)
	c.Assert(reader.Decode(&b), qt.IsNil)
	c.Assert(a.URL, qt.Equals, "sqlite://a.db")
	c.Assert(a.Error, qt.Equals, "")
	c.Assert(b.URL, qt.Equals, "sqlite://b.db")
	c.Assert(b.Error, qt.Not(qt.Equals), "")
}

func TestCompatMigrateDriftSeparatesNamesakeObjects(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	config := enterDriftProject(c)
	atlastest.SqliteExec(c, "a.db", "ALTER TABLE t1 ADD COLUMN email TEXT")
	atlastest.SqliteExec(c, "a.db", "CREATE INDEX email ON t1(email)")
	out, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-c", config, "--env", "local", "--format", "{{ json . }}")
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1, qt.Commentf("%s", stderr))
	var report struct {
		Changes []struct {
			Type, Object string
			Cmds         []string
		}
	}
	c.Assert(json.Unmarshal([]byte(out), &report), qt.IsNil)
	c.Assert(report.Changes, qt.HasLen, 2, qt.Commentf("%s", out))
	for _, change := range report.Changes {
		c.Assert(change.Object, qt.Equals, "t1.email")
		c.Assert(change.Cmds, qt.HasLen, 4, qt.Commentf("%s", out))
		c.Assert(change.Cmds[2], qt.Contains, "DROP TABLE")
	}
}

func TestCompatMigrateDriftMapsStatementsByObjectKind(t *testing.T) {
	c := qt.New(t)
	c.Setenv(driftVariable, "1")
	enterDriftProject(c)
	c.Assert(os.WriteFile("migrations/20240103000000_three.sql", []byte("ALTER TABLE t1 ADD COLUMN email TEXT;\nCREATE INDEX email ON t1(email);\n"), 0o600), qt.IsNil)
	_, _, err := atlastest.RunCompatStreams(c, "migrate", "hash", "--dir", "file://migrations")
	c.Assert(err, qt.IsNil)
	_, _, err = atlastest.RunCompatStreams(c, "migrate", "apply", "-u", "sqlite://a.db", "--dir", "file://migrations")
	c.Assert(err, qt.IsNil)
	atlastest.SqliteExec(c, "a.db", "DROP INDEX email")
	atlastest.SqliteExec(c, "a.db", "ALTER TABLE t1 DROP COLUMN email")
	out, stderr, err := atlastest.RunCompatStreams(c, "migrate", "drift", "-u", "sqlite://a.db", "--dir", "file://migrations", "--dev-url", "sqlite://dev?mode=memory", "--format", "{{ json . }}")
	c.Assert(exitcode.Code(err, 0), qt.Equals, 1, qt.Commentf("%s", stderr))
	var report struct {
		Changes []struct {
			Type, Object string
			Cmds         []string
		}
	}
	c.Assert(json.Unmarshal([]byte(out), &report), qt.IsNil)
	c.Assert(report.Changes, qt.HasLen, 2, qt.Commentf("%s", out))
	for _, change := range report.Changes {
		c.Assert(change.Object, qt.Equals, "t1.email")
		c.Assert(change.Cmds, qt.HasLen, 1, qt.Commentf("%s", out))
		c.Assert(change.Cmds[0], qt.Contains, strings.ToUpper(change.Type))
	}
}
