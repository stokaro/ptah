package atlas_test

import (
	"os"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestAtlasFilePlanStart(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	const before = "CREATE TABLE users(id INTEGER PRIMARY KEY);"
	c.Assert(os.WriteFile("old.sql", []byte(before), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("new.sql", []byte(before+" CREATE TABLE orders(id INTEGER PRIMARY KEY);"), 0o600), qt.IsNil)
	run := func(args ...string) string {
		c.Helper()
		out, stderr, code := runScript(c, args...)
		c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
		return out
	}
	run("schema", "plan", "--from", "file://old.sql", "--to", "file://new.sql", "--dev-url", "sqlite://dev.db", "--name", "add", "--save")
	run("schema", "plan", "validate", "--from", "file://old.sql", "--to", "file://new.sql", "--dev-url", "sqlite://dev.db", "--file", "file://add.plan.hcl")
	run("schema", "apply", "--url", "sqlite://target.db", "--dev-url", "sqlite://dev.db", "--to", "file://old.sql", "--auto-approve")
	args := []string{"schema", "apply", "--url", "sqlite://target.db", "--dev-url", "sqlite://dev.db", "--to", "file://new.sql", "--plan", "file://add.plan.hcl", "--auto-approve"}
	run(args...)
	verifyPolicySQL(c, "SELECT count(*) FROM sqlite_master WHERE name='orders'", "1")
	_, _, code := runScript(c, args...)
	c.Assert(code, qt.Equals, 1)
}

func TestFilePlanRefusesProjectTarget(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.WriteFile("atlas.hcl", []byte("env \"app\" {\n url = \"sqlite://target.db\"\n dev = \"sqlite://target.db\"\n}\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("old.sql", []byte("CREATE TABLE users(id INTEGER PRIMARY KEY);"), 0o600), qt.IsNil)
	_, stderr, code := runScript(c, "schema", "plan", "--env", "app", "--from", "file://old.sql", "--to", "file://old.sql", "--dry-run")
	c.Assert(code, qt.Equals, 1)
	c.Assert(stderr, qt.Contains, "--dev-url identifies the configured target database")
	_, err := os.Stat("target.db")
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
}

// A declaration about the dev server that is not a boolean is refused by every
// plan, also by one that builds nothing on a dev database.
func TestSchemaPlanRefusesAMalformedDevDeclaration(t *testing.T) {
	for _, name := range []string{"PTAH_TRUST_REPLAY_SQL", "PTAH_DEV_SERVER_DISPOSABLE"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			t.Setenv(name, "perhaps")
			c.Assert(os.WriteFile("new.sql", []byte("CREATE TABLE users(id INTEGER PRIMARY KEY);"), 0o600), qt.IsNil)
			_, stderr, code := runScript(c, "schema", "plan", "--from", "sqlite://target.db", "--to", "file://new.sql", "--dry-run")
			c.Assert(code, qt.Equals, 1)
			c.Assert(stderr, qt.Contains, name)
			_, err := os.Stat("target.db")
			c.Assert(err, qt.ErrorIs, os.ErrNotExist)
		})
	}
}
