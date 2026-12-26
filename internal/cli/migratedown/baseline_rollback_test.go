package migratedown_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/root"
)

// runMigrations runs one `ptah migrations` verb over an Atlas revision table.
func runMigrations(verb, dir, dbPath string, args ...string) (string, error) {
	cmd := root.NewRootCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(append([]string{
		"migrations", verb, "--db-url", "sqlite://" + filepath.ToSlash(dbPath),
		"--migrations-dir", dir, "--revision-format", "atlas",
	}, args...))
	err := cmd.Execute()
	return out.String(), err
}

// writeBaselinedDatabase writes the versions 1 to 3, each creating the table
// tN, and a database that holds t1 and t2, has a baseline at version 2, and
// applied version 3.
func writeBaselinedDatabase(c *qt.C) (dir, dbPath string) {
	c.Helper()
	dir, dbPath = c.TempDir(), filepath.Join(c.TempDir(), "baselined.db")
	for name, content := range map[string]string{
		"0000000001_a.up.sql": "CREATE TABLE t1 (id INTEGER PRIMARY KEY);\n", "0000000001_a.down.sql": "DROP TABLE t1;\n",
		"0000000002_b.up.sql": "CREATE TABLE t2 (id INTEGER PRIMARY KEY);\n", "0000000002_b.down.sql": "DROP TABLE t2;\n",
		"0000000003_c.up.sql": "CREATE TABLE t3 (id INTEGER PRIMARY KEY);\n", "0000000003_c.down.sql": "DROP TABLE t3;\n",
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
	}
	createTable(c, dbPath, "t1")
	createTable(c, dbPath, "t2")
	out, err := runMigrations("baseline", dir, dbPath, "--version", "2",
		"--shadow-db", "sqlite://"+filepath.ToSlash(filepath.Join(c.TempDir(), "shadow.db")))
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	out, err = runMigrations("up", dir, dbPath)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	return dir, dbPath
}

// A rollback below an Atlas baseline changes nothing, so the up after it has
// nothing to apply either.
func TestMigrateDownCommand_BelowABaseline_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "a covered version", args: []string{"--target", "1", "--confirm"}},
		{name: "everything", args: []string{"--target", "0", "--confirm"}},
		{name: "a covered version, dry run", args: []string{"--target", "1", "--dry-run"}},
		{name: "everything, dry run", args: []string{"--target", "0", "--dry-run"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir, dbPath := writeBaselinedDatabase(c)
			before := tableCensus(c, dbPath)

			out, err := runMigrations("down", dir, dbPath, test.args...)

			c.Assert(err, qt.ErrorMatches,
				`error running down migrations: cannot roll back to version [01]: it is below baseline 2, .*`,
				qt.Commentf("%s", out))
			c.Assert(tableCensus(c, dbPath), qt.DeepEquals, before)
			out, err = runMigrations("up", dir, dbPath)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		})
	}
}

// The refusal names `migrations set` as the way to a rollback below the
// baseline.
func TestMigrateDownCommand_BelowABaseline_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir, dbPath := writeBaselinedDatabase(c)
	out, err := runMigrations("set", dir, dbPath, "--version", "3")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))

	out, err = runMigrations("down", dir, dbPath, "--target", "0", "--confirm")

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(tableCensus(c, dbPath), qt.DeepEquals, []string{"atlas_schema_revisions"})
}
