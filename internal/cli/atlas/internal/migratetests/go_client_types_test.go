package migratetests_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas/internal/atlastest"
)

// The types below state what the Atlas Go client, atlasexec, decodes from the
// commands it runs: the field names and JSON kinds its documentation publishes,
// reduced to what this file asserts. They are written here so that the root
// module does not depend on the client. The arguments are the ones the client
// passes. "Use the Atlas Go client" in
// docs/site/src/content/docs/atlas/overview.md lists the calls that work; a
// change that breaks one of them breaks a decode here.

type clientEnv struct {
	Driver string
	URL    *struct{ Scheme, Host string }
	Dir    string
}

type clientFile struct {
	Name, Version, Description, Content string
}

type clientStatementError struct {
	Stmt, Text string
}

type clientAppliedFile struct {
	clientFile
	Skipped int
	Applied []string
	Error   *clientStatementError
}

type clientMigrateApply struct {
	clientEnv
	Pending         []clientFile
	Applied         []*clientAppliedFile
	Current, Target string
	Error           string
}

type clientMigrateStatus struct {
	Env           clientEnv
	Available     []clientFile
	Pending       []clientFile
	Applied       []*struct{ Version, Type string }
	Current, Next string
	Count, Total  int
	Status        string
	Error, SQL    string
}

type clientLint struct {
	Env   clientEnv
	Files []*struct {
		Name, Text, Error string
		Reports           []struct {
			Text        string
			Diagnostics []struct{ Text, Code string }
		}
	}
}

type clientMigrateDiff struct {
	Files []clientFile
	Dir   string
}

type clientMigrateDown struct {
	Planned  []clientFile
	Reverted []*clientAppliedFile
	Total    int
	URL      string
}

type clientSchemaApply struct {
	clientEnv
	Changes struct {
		Applied, Pending []string
		Error            *clientStatementError
	}
	Applied *clientAppliedFile
	Error   string
}

type clientSchemaPlan struct {
	Env  clientEnv
	File *struct{ Name, FromHash, ToHash, Migration string }
	Lint *clientLint
}

type clientSchemaClean struct {
	clientEnv
	Applied *clientAppliedFile
	Error   string
}

const clientJSON = "{{ json . }}"

// clientProject is a directory with two hashed migrations and a desired schema.
type clientProject struct {
	migrations, schema, database string
}

func newClientProject(c *qt.C, second string) clientProject {
	c.Helper()
	dir := c.TempDir()
	p := clientProject{
		migrations: filepath.Join(dir, "migrations"),
		schema:     filepath.Join(dir, "schema.sql"),
		database:   filepath.Join(dir, "app.db"),
	}
	c.Assert(os.MkdirAll(p.migrations, 0o700), qt.IsNil)
	files := map[string]string{
		filepath.Join(p.migrations, "20270101000001_users.sql"):  "CREATE TABLE users (id INTEGER PRIMARY KEY);\n",
		filepath.Join(p.migrations, "20270101000002_second.sql"): second,
		p.schema: "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);\n",
	}
	for name, body := range files {
		c.Assert(os.WriteFile(name, []byte(body), 0o600), qt.IsNil)
	}
	atlastest.WriteAtlasApplyProjectSum(c, p.migrations)
	return p
}

func (p clientProject) dir() string { return "file://" + filepath.ToSlash(p.migrations) }

func (p clientProject) url() string { return "sqlite://" + filepath.ToSlash(p.database) }

// decodeClient runs a command and decodes its standard output as the client
// does.
func decodeClient(c *qt.C, into any, args ...string) {
	c.Helper()
	stdout, stderr, err := atlastest.RunCompat(append(args, "--format", clientJSON)...)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	c.Assert(json.Unmarshal([]byte(stdout), into), qt.IsNil, qt.Commentf("%s", stdout))
}

func TestTheAtlasGoClientDecodesMigrateReports_HappyPath(t *testing.T) {
	c := qt.New(t)
	p := newClientProject(c, "CREATE TABLE pets (id INTEGER PRIMARY KEY);\n")

	var before clientMigrateStatus
	decodeClient(c, &before, "migrate", "status", "--dir", p.dir(), "--url", p.url())
	c.Assert(before.Status, qt.Equals, "PENDING")
	c.Assert(before.Next, qt.Equals, "20270101000001")
	c.Assert(before.Pending, qt.HasLen, 2)

	var apply clientMigrateApply
	decodeClient(c, &apply, "migrate", "apply", "--dir", p.dir(), "--url", p.url())
	c.Assert(apply.Driver, qt.Equals, "sqlite")
	c.Assert(apply.URL.Scheme, qt.Equals, "sqlite")
	c.Assert(apply.Target, qt.Equals, "20270101000002")
	c.Assert(apply.Applied, qt.HasLen, 2)
	c.Assert(apply.Applied[1].Version, qt.Equals, "20270101000002")
	c.Assert(apply.Applied[1].Applied, qt.DeepEquals, []string{"CREATE TABLE pets (id INTEGER PRIMARY KEY);"})
	c.Assert(apply.Applied[1].Error, qt.IsNil)

	var after clientMigrateStatus
	decodeClient(c, &after, "migrate", "status", "--dir", p.dir(), "--url", p.url())
	c.Assert(after.Status, qt.Equals, "OK")
	c.Assert(after.Current, qt.Equals, "20270101000002")
	c.Assert(after.Applied, qt.HasLen, 2)
}

func TestTheAtlasGoClientDecodesAFailedApply(t *testing.T) {
	c := qt.New(t)
	p := newClientProject(c, "INSERT INTO missing VALUES (1);\n")

	stdout, _, err := atlastest.RunCompat("migrate", "apply", "--dir", p.dir(), "--url", p.url(), "--format", clientJSON)
	c.Assert(err, qt.IsNotNil)

	var apply clientMigrateApply
	c.Assert(json.Unmarshal([]byte(stdout), &apply), qt.IsNil, qt.Commentf("%s", stdout))
	c.Assert(apply.Applied, qt.HasLen, 2)
	c.Assert(apply.Applied[1].Error, qt.IsNotNil)
	c.Assert(apply.Applied[1].Error.Stmt, qt.Equals, "INSERT INTO missing VALUES (1);")
	c.Assert(apply.Applied[1].Error.Text, qt.Contains, "no such table: missing")
}

func TestTheAtlasGoClientDecodesALintReport(t *testing.T) {
	c := qt.New(t)
	p := newClientProject(c, "DROP TABLE users;\n")

	stdout, _, err := atlastest.RunCompat("migrate", "lint", "--dir", p.dir(), "--dev-url", atlastest.FreshDevURL(c),
		"--latest", "1", "--format", clientJSON)
	c.Assert(err, qt.IsNotNil)

	var lint clientLint
	c.Assert(json.Unmarshal([]byte(stdout), &lint), qt.IsNil, qt.Commentf("%s", stdout))
	c.Assert(lint.Env.Driver, qt.Equals, "sqlite")
	c.Assert(lint.Files, qt.HasLen, 1)
	c.Assert(lint.Files[0].Name, qt.Equals, "20270101000002_second.sql")
	c.Assert(lint.Files[0].Reports[0].Diagnostics[0].Code, qt.Equals, "DS102")
}

func TestTheAtlasGoClientDecodesAMigrationDiff(t *testing.T) {
	c := qt.New(t)
	p := newClientProject(c, "CREATE TABLE pets (id INTEGER PRIMARY KEY);\n")

	var diff clientMigrateDiff
	decodeClient(c, &diff, "migrate", "diff", "next", "--dry-run", "--dir", p.dir(),
		"--to", "file://"+filepath.ToSlash(p.schema), "--dev-url", atlastest.FreshDevURL(c))

	c.Assert(diff.Files, qt.HasLen, 1)
	c.Assert(diff.Files[0].Name, qt.Matches, `\d{14}_next\.sql`)
	c.Assert(diff.Files[0].Content, qt.Contains, `ADD COLUMN "name"`)
}

// The client reads the URL of a rollback as a string, and the report holds an
// object, so the call returns an error after the rollback ran. The page says
// so. When this decode succeeds, correct the page.
func TestTheAtlasGoClientCannotDecodeARollback(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	migrations, database := filepath.Join(dir, "migrations"), filepath.Join(dir, "app.db")
	writeMigrateDownFixture(c, migrations, database)

	stdout, stderr, err := atlastest.RunCompat("migrate", "down", "--dir", "file://"+filepath.ToSlash(migrations),
		"--url", "sqlite://"+filepath.ToSlash(database), "--dev-url", atlastest.FreshDevURL(c), "--format", clientJSON)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))

	var down clientMigrateDown
	err = json.Unmarshal([]byte(stdout), &down)
	c.Assert(err, qt.ErrorMatches, `json: cannot unmarshal object into Go struct field .*URL of type string`)
	c.Assert(down.Reverted, qt.HasLen, 1)
}

func TestTheAtlasGoClientDecodesSchemaReports_HappyPath(t *testing.T) {
	c := qt.New(t)
	p := newClientProject(c, "CREATE TABLE pets (id INTEGER PRIMARY KEY);\n")
	to := "file://" + filepath.ToSlash(p.schema)

	var plan clientSchemaPlan
	decodeClient(c, &plan, "schema", "plan", "--dry-run", "--from", p.url(), "--to", to, "--dev-url", atlastest.FreshDevURL(c))
	c.Assert(plan.File, qt.IsNotNil)
	c.Assert(plan.File.FromHash, qt.Not(qt.Equals), plan.File.ToHash)
	c.Assert(plan.File.Migration, qt.Contains, `CREATE TABLE "users"`)

	var preview clientSchemaApply
	decodeClient(c, &preview, "schema", "apply", "--dry-run", "--url", p.url(), "--to", to, "--dev-url", atlastest.FreshDevURL(c))
	c.Assert(preview.Changes.Pending, qt.HasLen, 1)
	c.Assert(preview.Changes.Applied, qt.HasLen, 0)

	var apply clientSchemaApply
	decodeClient(c, &apply, "schema", "apply", "--auto-approve", "--url", p.url(), "--to", to, "--dev-url", atlastest.FreshDevURL(c))
	c.Assert(apply.Driver, qt.Equals, "sqlite")
	c.Assert(apply.Changes.Applied, qt.HasLen, 1)
	c.Assert(apply.Changes.Error, qt.IsNil)

	var clean clientSchemaClean
	decodeClient(c, &clean, "schema", "clean", "--auto-approve", "--url", p.url())
	c.Assert(clean.Applied, qt.IsNotNil)
	c.Assert(clean.Applied.Applied, qt.DeepEquals, []string{`DROP TABLE IF EXISTS "users"`})
}
