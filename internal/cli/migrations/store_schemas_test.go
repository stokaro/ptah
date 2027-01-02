package migrations_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/cli/root"
	"ptah.run/internal/ociregistrytest"
)

// storedRun is a published history of two migrations on SQLite, and a database
// that applied the first.
type storedRun struct {
	dir, reference, target string
}

func newStoredRun(c *qt.C, pushFlags ...string) storedRun {
	c.Helper()
	dir := c.TempDir()
	migrations := filepath.Join(dir, "migrations")
	c.Assert(os.Mkdir(migrations, 0o750), qt.IsNil)
	for name, content := range map[string]string{
		"0000000001_users.up.sql":   "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);\n",
		"0000000001_users.down.sql": "DROP TABLE users;\n",
		"0000000002_email.up.sql":   "CREATE INDEX users_email ON users (email);\n",
		"0000000002_email.down.sql": "DROP INDEX users_email;\n",
	} {
		c.Assert(os.WriteFile(filepath.Join(migrations, name), []byte(content), 0o600), qt.IsNil)
	}
	run := storedRun{
		dir: dir, reference: ociregistrytest.Start(c, "app/migrations").Reference("v1"),
		target: "sqlite://" + filepath.ToSlash(filepath.Join(dir, "target.db")),
	}
	args := []string{"push", run.reference, "--plain-http", "--migrations-dir", migrations}
	code, _, stderr := runMigrations(c, append(args, pushFlags...)...)
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	code, _, stderr = runMigrations(c, "up", "--db-url", run.target, "--migrations-dir", run.reference, "--plain-http", "--to-version", "1")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	return run
}

func shadowFile(c *qt.C) string {
	c.Helper()
	return "sqlite://" + filepath.ToSlash(filepath.Join(c.TempDir(), "shadow.db"))
}

func runMigrations(c *qt.C, args ...string) (code int, stdout, stderr string) {
	c.Helper()
	cmd := root.NewRootCommand()
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	code = root.RunContext(c.Context(), cmd, append([]string{"migrations"}, args...)...)
	return code, out.String(), errOut.String()
}

func (r storedRun) exec(c *qt.C, statement string) {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), r.target)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	_, err = conn.ExecContext(c.Context(), statement)
	c.Assert(err, qt.IsNil)
}

func (r storedRun) drift(c *qt.C, flags ...string) (code int, stdout, stderr string) {
	c.Helper()
	return runMigrations(c, append([]string{"drift", "--db-url", r.target, "--migrations-dir", r.reference, "--plain-http"}, flags...)...)
}

func TestMigrationsPushStoreSchemas_DriftNeedsNoShadowDatabase(t *testing.T) {
	c := qt.New(t)
	run := newStoredRun(c, "--store-schemas", "--shadow-db", shadowFile(c))

	code, stdout, stderr := run.drift(c)
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	c.Assert(stdout, qt.Contains, "Current version: 1\nExpected schema: stored with the migration directory\nPending migrations: 1\n")

	run.exec(c, "ALTER TABLE users ADD COLUMN nickname TEXT")
	code, stdout, _ = run.drift(c, "--format=json")
	c.Assert(code, qt.Equals, 1)
	var report struct {
		Check struct {
			Outcome        string `json:"outcome"`
			ExpectedSchema string `json:"expected_schema"`
			Findings       []struct {
				Message string `json:"message"`
			} `json:"findings"`
		} `json:"check"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(report.Check.Outcome+" "+report.Check.ExpectedSchema, qt.Equals, "drifted stored")
	c.Assert(report.Check.Findings, qt.HasLen, 1)
	c.Assert(report.Check.Findings[0].Message, qt.Equals, "extra column users.nickname")

	// The check before an apply refuses the same database, and applies nothing.
	code, _, stderr = runMigrations(c, "up", "--db-url", run.target, "--migrations-dir", run.reference, "--plain-http", "--check-drift")
	c.Assert(code, qt.Equals, 1)
	c.Assert(stderr, qt.Contains, "extra column users.nickname")
}

// --shadow-db asks for a replay, so a person can compare the two answers.
func TestMigrationsDrift_ShadowDatabaseIsUsedWhereItIsGiven(t *testing.T) {
	c := qt.New(t)
	run := newStoredRun(c, "--store-schemas", "--shadow-db", shadowFile(c))
	code, stdout, stderr := run.drift(c, "--shadow-db", shadowFile(c))
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	c.Assert(stdout, qt.Contains, "Expected schema: replayed on the shadow database\n")
}

// A history that no stored schema is for asks for the shadow database. The
// report does not read the database as clean or as drifted.
func TestMigrationsDrift_AsksForAShadowDatabase(t *testing.T) {
	c := qt.New(t)
	run := newStoredRun(c)
	code, stdout, stderr := run.drift(c)
	c.Assert(code, qt.Equals, 2)
	c.Assert(stdout, qt.Equals, "")
	c.Assert(stderr, qt.Contains, "--shadow-db is required: the applied history is replayed on a disposable shadow database; "+
		"the migration directory has no stored schemas")

	code, _, stderr = runMigrations(c, "up", "--db-url", run.target, "--migrations-dir", run.reference, "--plain-http", "--check-drift")
	c.Assert(code, qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "--check-drift requires --shadow-db: ")
	c.Assert(stderr, qt.Contains, "the migration directory has no stored schemas")
}

// The stored schemas are a layer of the artifact and no file of the directory.
func TestMigrationsPull_LeavesTheStoredSchemasOut(t *testing.T) {
	c := qt.New(t)
	run := newStoredRun(c, "--store-schemas", "--shadow-db", shadowFile(c))
	out := filepath.Join(run.dir, "pulled")
	code, _, stderr := runMigrations(c, "pull", run.reference, "--plain-http", "--output", out)
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	entries, err := os.ReadDir(out)
	c.Assert(err, qt.IsNil)
	c.Assert(entries, qt.HasLen, 4)
}

func TestMigrationsPushStoreSchemas_FailurePath(t *testing.T) {
	c := qt.New(t)
	shadow, used := shadowFile(c), shadowFile(c)
	conn, err := dbschema.ConnectToDatabase(c.Context(), used)
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(c.Context(), "CREATE TABLE kept (id INTEGER)")
	c.Assert(err, qt.IsNil)
	dbschema.CloseAndWarn(conn)
	dir := c.TempDir()
	for name, content := range map[string]string{"0000000001_a.up.sql": "CREATE TABLE a (id INTEGER);\n", "0000000001_a.down.sql": "DROP TABLE a;\n"} {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
	}
	tests := []struct {
		name  string
		flags []string
		want  string
	}{
		{name: "no shadow database", flags: []string{"--store-schemas"}, want: "--store-schemas requires --shadow-db"},
		{name: "a shadow database alone", flags: []string{"--shadow-db", shadow}, want: "--shadow-db is used only by --store-schemas"},
		{name: "schemas alone", flags: []string{"--schemas", "a"}, want: "--schemas is used only by --store-schemas"},
		{name: "trust alone", flags: []string{"--trust-replay-sql"}, want: "--trust-replay-sql is used only by --store-schemas"},
		{name: "a shadow database that holds a table", flags: []string{"--store-schemas", "--shadow-db", used}, want: `--store-schemas: applied history shadow check failed: connected database is not clean: found table "kept"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			registry := ociregistrytest.Start(c, "app/migrations")
			code, stdout, stderr := runMigrations(c, append([]string{"push", registry.Reference("v1"), "--plain-http", "--migrations-dir", dir}, test.flags...)...)
			c.Assert(code, qt.Equals, 2)
			c.Assert(stdout, qt.Equals, "")
			c.Assert(stderr, qt.Contains, test.want)
			c.Assert(registry.Requests(), qt.Equals, int64(0))
		})
	}
}
