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
	out, stderr, code = runScript(c, "schema", "lint", "--env", "ci", "--schema", "other")
	c.Assert(code, qt.Equals, 1, qt.Commentf("%s %s", out, stderr))
	c.Assert(out+stderr, qt.Contains, `table name "users"`)
}
