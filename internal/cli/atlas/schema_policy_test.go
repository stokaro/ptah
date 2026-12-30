package atlas_test

import (
	"os"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestSchemaLintPolicyFromEnv(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "ci" {
 dev="sqlite://dev.db"
 src="file://schema.sql"
 lint {
 naming {
 match="^t_"
 error=true
 }
 }
 }`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("schema.sql", []byte("CREATE TABLE users (id int);"), 0o600), qt.IsNil)
	stdout, stderr, code := runScript(c, "schema", "lint", "--env", "ci")
	c.Assert(code, qt.Equals, 1, qt.Commentf("%s %s", stdout, stderr))
	c.Assert(stdout+stderr, qt.Contains, `table name "users"`)
}

func TestSchemaLintScope(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.WriteFile(".ptah-lint.yaml", []byte("naming:\n  severity: error\n  table:\n    match: '^t_'\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("schema.sql", []byte("CREATE TABLE app.t_users (id int); CREATE TABLE other.users (id int);"), 0o600), qt.IsNil)
	stdout, stderr, code := runScript(c, "schema", "lint", "--url", "file://schema.sql", "--dev-url", "postgres://localhost/dev", "--schema", "app")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s %s", stdout, stderr))
	c.Assert(stdout, qt.Contains, "0 findings")
}

func TestSchemaLintEnvScope(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.WriteFile(".ptah-lint.yaml", []byte("naming:\n  severity: error\n  table:\n    match: '^t_'\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("schema.sql", []byte("CREATE TABLE app.t_users (id int); CREATE TABLE other.users (id int);"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", []byte("env \"ci\" {\n dev=\"postgres://localhost/dev\"\n src=\"file://schema.sql\"\n schemas=[\"app\"]\n}\n"), 0o600), qt.IsNil)
	out, stderr, code := runScript(c, "schema", "lint", "--env", "ci")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s %s", out, stderr))
	c.Assert(out, qt.Contains, "0 findings")
	unsetSchemaEnv(c)
	t.Setenv("PTAH_SCHEMAS", " , ")
	out, stderr, code = runScript(c, "schema", "lint", "--env", "ci")
	c.Assert(code, qt.Equals, 1)
	c.Assert(out+stderr, qt.Contains, "PTAH_SCHEMAS")
	t.Setenv("PTAH_SCHEMAS", "other")
	out, stderr, code = runScript(c, "schema", "lint", "--env", "ci")
	c.Assert(code, qt.Equals, 1, qt.Commentf("%s %s", out, stderr))
	c.Assert(out+stderr, qt.Contains, `table name "users"`)
	t.Setenv("PTAH_SCHEMA", "app")
	out, stderr, code = runScript(c, "schema", "lint", "--env", "ci")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s %s", out, stderr))
	c.Assert(out, qt.Contains, "0 findings")
	out, stderr, code = runScript(c, "schema", "lint", "--env", "ci", "--schema", "other")
	c.Assert(code, qt.Equals, 1, qt.Commentf("%s %s", out, stderr))
	c.Assert(out+stderr, qt.Contains, `table name "users"`)
}

func TestSchemaLintUsesBothURLs(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.WriteFile("input.sql", []byte("CREATE TABLE users(id INTEGER PRIMARY KEY);"), 0o600), qt.IsNil)
	run := func(src, dev string) (string, int) {
		c.Helper()
		out, stderr, code := runScript(c, "schema", "lint", "--url", src, "--dev-url", dev)
		return out + stderr, code
	}
	out, code := run("file://input.sql", "sqlite://offline.db")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "0 findings")
	_, err := os.Stat("offline.db")
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	out, code = run("file://absent.sql", "sqlite://offline.db")
	c.Assert(code, qt.Equals, 1)
	c.Assert(out, qt.Contains, "absent.sql")
	out, code = run("file://input.sql", "unknown://dev")
	c.Assert(code, qt.Equals, 1)
	c.Assert(out, qt.Contains, "unsupported --dev-url dialect")
}

func TestSchemaLintRefusesEmptyProjectScope(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	unsetSchemaEnv(c)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "ci" {
  dev = "sqlite://offline.db"
  src = "file://schema.sql"
  schemas = [","]
}`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("schema.sql", []byte("CREATE TABLE users(id INTEGER PRIMARY KEY);"), 0o600), qt.IsNil)
	out, stderr, code := runScript(c, "schema", "lint", "--env", "ci")
	c.Assert(code, qt.Equals, 1)
	c.Assert(out+stderr, qt.Contains, `env "ci": schemas value ",": every field is empty`)
}
