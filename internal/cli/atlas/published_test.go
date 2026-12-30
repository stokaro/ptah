package atlas_test

import (
	"os"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestPublishedLint(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	for _, dir := range []string{"migrations", "published"} {
		c.Assert(os.Mkdir(dir, 0o700), qt.IsNil)
		c.Assert(os.WriteFile(dir+"/1.sql", []byte("CREATE TABLE users (id int);"), 0o600), qt.IsNil)
		c.Assert(os.WriteFile(dir+"/2.sql", []byte("DROP TABLE users;"), 0o600), qt.IsNil)
	}
	c.Assert(os.WriteFile("migrations/3.sql", []byte("CREATE TABLE products (id int);"), 0o600), qt.IsNil)
	stdout, stderr, code := runScript(c, "migrate", "lint", "--dir", "file://migrations", "--base", "file://published", "--dev-url", "sqlite://dev.db")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s %s", stdout, stderr))
	c.Assert(stdout, qt.Contains, "no diagnostics found")
}
func TestPublishedLintRefusals(t *testing.T) {
	for _, test := range []struct {
		name, want string
		opts       []string
	}{
		{"missing", "--base", nil},
		{"git", "mutually exclusive", []string{"--git-base", "foo"}},
		{"latest", "mutually exclusive", []string{"--latest", "0"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			c.Assert(os.Mkdir("migrations", 0o700), qt.IsNil)
			_, stderr, code := runScript(c, append([]string{"migrate", "lint", "--dir", "file://migrations", "--base", "file://missing", "--dev-url", "sqlite://dev.db"}, test.opts...)...)
			c.Assert(code, qt.Equals, 1)
			c.Assert(stderr, qt.Contains, test.want)
		})
	}
}
