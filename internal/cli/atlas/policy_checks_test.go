package atlas_test

import (
	"os"
	"testing"

	qt "github.com/frankban/quicktest"
)

func lintWithPolicy(c *qt.C, policy, sql string) (int, string) {
	c.Helper()
	c.Assert(os.Mkdir("migrations", 0o700), qt.IsNil)
	c.Assert(os.WriteFile("migrations/1.sql", []byte("CREATE TABLE t(id int);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("migrations/2.sql", []byte(sql), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", []byte("env \"ci\" {\n dev=\"sqlite://dev.db\"\n lint {\n"+policy+"\n }\n}"), 0o600), qt.IsNil)
	stdout, stderr, code := runScript(c, "migrate", "lint", "--env", "ci", "--latest", "1")
	return code, stdout + stderr
}
func TestLintCheckPolicy(t *testing.T) {
	for _, test := range []struct {
		name, policy, sql, want string
		code                    int
	}{
		{"check overrides analyzer", `check "MF103" { error = true }
 data_depend { error = false }`, "ALTER TABLE t ADD COLUMN z int NOT NULL;", "MF103", 1},
		{"skip", `check "DS102" { skip = true }`, "DROP TABLE t;", "no diagnostics found", 0},
		{"unknown", `check "DS9999" { skip = true }`, "SELECT 1;", "unknown lint check", 1},
		{"first match", `statement {
 error = true
 allow "safe" { match = "ADD COLUMN q" }
 deny "others" { match = "ADD COLUMN" }
 }`, "ALTER TABLE t ADD COLUMN q text;", "no diagnostics found", 0},
		{"deny", `statement {
 error = true
 deny "new-columns" {
 match = "(?i)add column"
 message = "review columns"
 }
 allow "later" { match = "ADD COLUMN" }
 }`, "ALTER TABLE t ADD COLUMN q text;", "review columns", 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			code, output := lintWithPolicy(c, test.policy, test.sql)
			c.Assert(code, qt.Equals, test.code, qt.Commentf("%s", output))
			c.Assert(output, qt.Contains, test.want)
			c.Assert(output, qt.Not(qt.Contains), "ignored for Atlas")
		})
	}
}
