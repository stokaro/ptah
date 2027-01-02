//go:build integration

package integration_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// A migration over a table with a foreign key, a CHECK and a key of one name has
// a down file that gives each of them back, whether the migration touches them
// or only the column beside them, and takes each away where the migration added
// it.
func TestMigrationsGenerateMySQLConstraintsOfOneNameE2E(t *testing.T) {
	const parent = "CREATE TABLE p (id INT PRIMARY KEY);\nCREATE TABLE t (id INT PRIMARY KEY, x INT"
	const held = parent + ", CONSTRAINT c1 CHECK (x > 0), CONSTRAINT c1 UNIQUE (x), CONSTRAINT c1 FOREIGN KEY (x) REFERENCES p (id));\n"
	const without = parent + ");\n"
	all := []string{"CHECK", "FOREIGN KEY", "UNIQUE"}
	tests := []struct {
		name, before, after string
		kinds, changed      []string
	}{
		{name: "a column beside them", before: held, kinds: all, changed: all,
			after: parent + ", z INT, CONSTRAINT c1 CHECK (x > 0), CONSTRAINT c1 UNIQUE (x), CONSTRAINT c1 FOREIGN KEY (x) REFERENCES p (id));\n"},
		{name: "all leave", before: held, after: without, kinds: all},
		{name: "all are added", before: without, after: held, changed: all},
		{name: "the check and the foreign key leave", before: held, kinds: all,
			after: parent + ", CONSTRAINT c1 UNIQUE (x));\n", changed: []string{"UNIQUE"}},
		{name: "the check changes", before: held, kinds: all, changed: all,
			after: parent + ", CONSTRAINT c1 CHECK (x > 1), CONSTRAINT c1 UNIQUE (x), CONSTRAINT c1 FOREIGN KEY (x) REFERENCES p (id));\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
			database, url := scratch.builtAs(c, "namesakes", test.before)
			dir := c.TempDir()
			run := func(args ...string) {
				c.Helper()
				result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, append(args, "--db-url", url, "--migrations-dir", dir)...)
				c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%v\nstdout:\n%s\nstderr:\n%s", args, result.Stdout, result.Stderr))
			}

			run("migrations", "generate", "--name", "change", "--schema-file", strings.TrimPrefix(writeSchemaFile(c, test.after), "file://"))
			run("migrations", "up", "--allow-destructive")
			c.Assert(scratch.kindsNamed(c, database, "c1"), qt.DeepEquals, test.changed)

			run("migrations", "down", "--limit", "1", "--confirm")
			c.Assert(scratch.kindsNamed(c, database, "c1"), qt.DeepEquals, test.kinds)
			synced := applySchemaFile(c, url, test.before, "--dry-run")
			c.Assert(synced.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", synced.Stdout, synced.Stderr))
			c.Assert(synced.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}
