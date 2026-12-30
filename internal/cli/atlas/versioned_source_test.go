package atlas_test

import (
	"os"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestVersionedSchemaSource(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.Mkdir("migrations", 0o700), qt.IsNil)
	c.Assert(os.WriteFile("migrations/20260101_base.sql", []byte("CREATE TABLE before_cutoff (id INTEGER PRIMARY KEY);"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("migrations/20260102_later.sql", []byte("CREATE TABLE after_cutoff (id INTEGER PRIMARY KEY);"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("wanted.sql", []byte("CREATE TABLE before_cutoff (id INTEGER PRIMARY KEY);"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "baseline" {
 url="sqlite://target.db"
 dev="sqlite://dev.db"
 src="file://migrations?version=20260101"
 }`), 0o600), qt.IsNil)
	check := func(args ...string) string {
		c.Helper()
		out, stderr, code := runScript(c, args...)
		c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
		return out
	}
	check("migrate", "hash", "--dir", "file://migrations")
	const source = "file://migrations?version=20260101&format=atlas"
	for _, out := range []string{
		check("schema", "inspect", "--url", source, "--dev-url", "sqlite://dev.db"),
		check("schema", "apply", "--url", "sqlite://target.db", "--to", source, "--dev-url", "sqlite://dev.db", "--dry-run"),
		check("schema", "apply", "--env", "baseline", "--dry-run"),
	} {
		c.Assert(out, qt.Contains, "before_cutoff")
		c.Assert(strings.Contains(out, "after_cutoff"), qt.IsFalse)
	}
	out := check("schema", "diff", "--from", source, "--to", "file://wanted.sql", "--dev-url", "sqlite://dev.db")
	c.Assert(strings.Contains(out, "after_cutoff"), qt.IsFalse)
	full := check("schema", "inspect", "--url", "file://migrations?format=atlas", "--dev-url", "sqlite://dev.db")
	c.Assert(full, qt.Contains, "after_cutoff")
	for _, test := range []struct{ url, want string }{
		{"file://migrations?version=99999", "99999"},
		{"file://migrations?version=1&version=2", "version"},
		{"file://migrations?unknown=1", "unknown"},
		{"file://wanted.sql?version=1", "schema file URL query"},
	} {
		_, stderr, code := runScript(c, "schema", "inspect", "--url", test.url, "--dev-url", "sqlite://dev.db")
		c.Assert(code, qt.Equals, 1, qt.Commentf("%s", stderr))
		c.Assert(stderr, qt.Contains, test.want)
	}
	c.Assert(os.WriteFile("migrations/20260102_later.sql", []byte("SELECT 1;"), 0o600), qt.IsNil)
	_, _, code := runScript(c, "schema", "inspect", "--url", source, "--dev-url", "sqlite://dev.db")
	c.Assert(code, qt.Equals, 1)
}
