package root_test

import (
	"encoding/json"
	"os"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestLintProjectAndPolicyPaths(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.Mkdir("changes", 0o700), qt.IsNil)
	c.Assert(os.WriteFile("changes/0000000001_create_users.up.sql", []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("changes/0000000001_create_users.down.sql", []byte("DROP TABLE users;"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("staging.yaml", []byte("migration:\n  dir: changes\nlint:\n  dialect: postgres\n"), 0o600), qt.IsNil)
	t.Setenv("PTAH_CONFIG", "staging.yaml")
	stdout, stderr, code := runRoot(c, "migrations", "lint", "--format", "json")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	var report struct {
		Dialect string `json:"dialect"`
	}
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(report.Dialect, qt.Equals, "postgres")

	c.Assert(os.WriteFile("invalid.yaml", []byte("dialect: otherdb\n"), 0o600), qt.IsNil)
	t.Setenv("PTAH_LINT_CONFIG", "invalid.yaml")
	_, stderr, code = runRoot(c, "migrations", "lint", "--config", "staging.yaml")
	c.Assert(code, qt.Equals, 2)
	c.Assert(stderr, qt.Contains, `unsupported lint dialect "otherdb"`)

	c.Assert(os.WriteFile("policy.yaml", []byte("dialect: postgres\n"), 0o600), qt.IsNil)
	t.Setenv("PTAH_CONFIG", "missing.yaml")
	stdout, stderr, code = runRoot(c, "migrations", "lint", "--config", "staging.yaml", "--lint-config", "policy.yaml")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	c.Assert(stdout, qt.Contains, "No lint findings.")
}
