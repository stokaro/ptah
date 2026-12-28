package root_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestMigrationDirectoryBinding(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	t.Setenv("PTAH_DIR", "test-cases")
	t.Setenv("PTAH_MIGRATIONS_DIR", "selected")
	for _, dir := range []string{"selected", "other"} {
		c.Assert(os.Mkdir(dir, 0o700), qt.IsNil)
		c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.up.sql"), []byte("CREATE TABLE a(id integer);\n"), 0o600), qt.IsNil)
		c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.down.sql"), []byte("DROP TABLE a;\n"), 0o600), qt.IsNil)
	}
	_, stderr, err := executeRootCommand("migrations", "hash")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	_, err = os.Stat(filepath.Join("selected", "ptah.sum"))
	c.Assert(err, qt.IsNil)
	_, _, err = executeRootCommand("migrations", "hash", "--migrations-dir", "other")
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join("selected", "0000000001_init.up.sql"), []byte("DROP TABLE users;\n"), 0o600), qt.IsNil)
	out, stderr, err := executeRootCommand("migrations", "validate")
	c.Assert(err, qt.ErrorMatches, "migration directory integrity check failed")
	c.Assert(out+stderr, qt.Contains, "changed: 0000000001_init.up.sql")
	_, _, err = executeRootCommand("migrations", "validate", "--migrations-dir", "other")
	c.Assert(err, qt.IsNil)
	_, _, err = executeRootCommand("migrations", "hash")
	c.Assert(err, qt.IsNil)
	out, stderr, err = executeRootCommand("migrations", "lint", "--fail-on", "none")
	c.Assert(err, qt.IsNil, qt.Commentf("%s %s", out, stderr))
	c.Assert(out, qt.Contains, "destructive/drop-table")
	out, _, err = executeRootCommand("migrations", "lint", "--migrations-dir", "other", "--fail-on", "none")
	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Not(qt.Contains), "destructive/drop-table")
}

func TestVerifySumWarnsAboutAtlasIgnore(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "20240101000000_a.sql"), []byte("CREATE TABLE a(id integer);\n"), 0o600), qt.IsNil)
	_, stderr, err := executeRootCommand("migrations", "hash", "--migrations-dir", dir, "--dir-format", "atlas")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	c.Assert(os.WriteFile(filepath.Join(dir, "20240102000000_b.sql"), []byte("-- atlas:sum ignore\nCREATE TABLE b(id integer);\n"), 0o600), qt.IsNil)
	out, stderr, err := executeRootCommand("migrations", "up", "--migrations-dir", dir, "--dir-format", "atlas", "--db-url", "sqlite://:memory:", "--verify-sum")
	c.Assert(err, qt.IsNil, qt.Commentf("%s %s", out, stderr))
	c.Assert(stderr, qt.Contains, "20240102000000_b.sql carries atlas:sum ignore")
}
