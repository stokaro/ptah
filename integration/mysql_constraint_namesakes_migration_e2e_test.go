//go:build integration

package integration_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// namesakeChange is a migration over a table t whose constraints have the name
// c1, with the kinds t holds before and after it.
type namesakeChange struct {
	name, before, after string
	kinds, changed      []string
}

// roundTrip generates the migration on a database of engine, runs it up and
// down, and reads the kinds of c1 back after each. The database then plans
// nothing against the schema it started from.
func (n namesakeChange) roundTrip(c *qt.C, engine dbtarget.Engine) {
	c.Helper()
	scratch := newMySQLFamilyScratch(c, engine)
	database, url := scratch.builtAs(c, "namesakes", n.before)
	dir := c.TempDir()
	run := func(args ...string) {
		c.Helper()
		result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, append(args, "--db-url", url, "--migrations-dir", dir)...)
		c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%v\nstdout:\n%s\nstderr:\n%s", args, result.Stdout, result.Stderr))
	}

	run("migrations", "generate", "--name", "change", "--schema-file", strings.TrimPrefix(writeSchemaFile(c, n.after), "file://"))
	run("migrations", "up", "--allow-destructive")
	c.Assert(scratch.kindsNamed(c, database, "c1"), qt.DeepEquals, n.changed)

	run("migrations", "down", "--limit", "1", "--confirm")
	c.Assert(scratch.kindsNamed(c, database, "c1"), qt.DeepEquals, n.kinds)
	synced := applySchemaFile(c, url, n.before, "--dry-run")
	c.Assert(synced.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", synced.Stdout, synced.Stderr))
	c.Assert(synced.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}

const (
	namesakeParent = "CREATE TABLE p (id INT PRIMARY KEY);\n"
	namesakeTable  = namesakeParent + "CREATE TABLE t (id INT PRIMARY KEY, x INT"
	namesakeKeys   = ", CONSTRAINT c1 UNIQUE (x), CONSTRAINT c1 FOREIGN KEY (x) REFERENCES p (id)"
)

// A migration over a table with a foreign key, a CHECK and a key of one name has
// a down file that gives each of them back, whether the migration touches them
// or only the column beside them, and takes each away where the migration added
// it, or the table with them.
func TestMigrationsGenerateMySQLConstraintsOfOneNameE2E(t *testing.T) {
	const held, without = namesakeTable + ", CONSTRAINT c1 CHECK (x > 0)" + namesakeKeys + ");\n", namesakeTable + ");\n"
	all := []string{"CHECK", "FOREIGN KEY", "UNIQUE"}
	for _, test := range []namesakeChange{
		{name: "a column beside them", before: held, kinds: all, changed: all,
			after: namesakeTable + ", z INT, CONSTRAINT c1 CHECK (x > 0)" + namesakeKeys + ");\n"},
		{name: "all leave", before: held, after: without, kinds: all},
		{name: "all are added", before: without, after: held, changed: all},
		{name: "the table is added", before: namesakeParent, after: held, changed: all},
		{name: "the check and the foreign key leave", before: held, kinds: all,
			after: namesakeTable + ", CONSTRAINT c1 UNIQUE (x));\n", changed: []string{"UNIQUE"}},
		{name: "the check changes", before: held, kinds: all, changed: all,
			after: namesakeTable + ", CONSTRAINT c1 CHECK (x > 1)" + namesakeKeys + ");\n"},
	} {
		t.Run(test.name, func(t *testing.T) { test.roundTrip(qt.New(t), dbtarget.MySQLAdmin) })
	}
}

// MariaDB keeps the names of a foreign key and a UNIQUE apart, and answers Error
// 1826 to a CHECK that has the name of either. No file is written for one.
func TestMigrationsGenerateMariaDBConstraintsOfOneNameE2E(t *testing.T) {
	const held, without = namesakeTable + namesakeKeys + ");\n", namesakeTable + ");\n"
	keys := []string{"FOREIGN KEY", "UNIQUE"}
	for _, test := range []namesakeChange{
		{name: "a column beside them", before: held, kinds: keys, changed: keys, after: namesakeTable + ", z INT" + namesakeKeys + ");\n"},
		{name: "both leave", before: held, after: without, kinds: keys},
		{name: "both are added", before: without, after: held, changed: keys},
		{name: "the table is added", before: namesakeParent, after: held, changed: keys},
	} {
		t.Run(test.name, func(t *testing.T) { test.roundTrip(qt.New(t), dbtarget.MariaDBAdmin) })
	}
	t.Run("a check beside them", func(t *testing.T) {
		c := qt.New(t)
		_, url := newMySQLFamilyScratch(c, dbtarget.MariaDBAdmin).builtAs(c, "namesakes", without)
		dir := c.TempDir()

		result := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, "migrations", "generate", "--name", "change", "--db-url", url,
			"--migrations-dir", dir, "--schema-file", strings.TrimPrefix(writeSchemaFile(c, namesakeTable+", CONSTRAINT c1 CHECK (x > 0), CONSTRAINT c1 UNIQUE (x));\n"), "file://"))

		c.Assert(result.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", result.Stdout, result.Stderr))
		c.Assert(result.Stderr, qt.Contains, `cannot project conflicting addition of constraint "c1"`)
	})
}
