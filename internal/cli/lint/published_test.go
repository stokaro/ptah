package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestPublishedMigrationSelection(t *testing.T) {
	c := qt.New(t)
	dir, base := t.TempDir(), t.TempDir()
	for _, path := range []string{base, dir} {
		writeLintTestFile(c, path, "0000000001_old.up.sql", "DROP TABLE old_data;\n")
		writeLintTestFile(c, path, "0000000001_old.down.sql", "CREATE TABLE old_data (id INT);\n")
	}
	writeLintTestFile(c, dir, "0000000002_new.up.sql", "ALTER TABLE users DROP COLUMN legacy;\n")
	writeLintTestFile(c, dir, "0000000002_new.down.sql", "ALTER TABLE users ADD COLUMN legacy TEXT;\n")
	stdout, stderr, err := execute("--migrations-dir", dir, "--format", "json", "--fail-on", "none", "--base", base)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	c.Assert(stdout, qt.Contains, "destructive/drop-column")
	c.Assert(stdout, qt.Not(qt.Contains), "destructive/drop-table")
}
func TestPublishedMigrationConflicts(t *testing.T) {
	for _, test := range []struct{ name, base, local, want string }{
		{"missing", "DROP TABLE old_data;", "", "missing locally"},
		{"edited", "DROP TABLE old_data;", "DROP TABLE other;", "differs"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir, base := t.TempDir(), t.TempDir()
			writeLintTestFile(c, base, "1_old.sql", test.base)
			writeLintTestFile(c, dir, "2_new.sql", "SELECT 1;")
			for _, name := range existingFile(test.local) {
				writeLintTestFile(c, dir, name, test.local)
			}
			_, stderr, err := execute("--migrations-dir", dir, "--dir-format", "atlas", "--base", base)
			c.Assert(err, qt.IsNotNil)
			c.Assert(stderr, qt.Contains, test.want)
		})
	}
}
func existingFile(content string) []string {
	if content == "" {
		return nil
	}
	return []string{"1_old.sql"}
}
