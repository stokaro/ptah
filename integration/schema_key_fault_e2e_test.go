//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// keyFaultRuns are the commands that write the DDL of a table a schema file
// adds. Each reads keys.yaml beside table.yaml in its working directory, where
// target.db is an empty database. SQLite needs no server, so the rows run on
// every platform.
var keyFaultRuns = []struct {
	name     string
	target   clirun.Target
	args     []string
	wantExit int
	prefix   string
}{
	{name: "schema render", target: clirun.Ptah, wantExit: 2, prefix: "error: error rendering sqlite schema: ",
		args: []string{"schema", "render", "--dialect", "sqlite", "--schema-file", "table.yaml", "--schema-file", "keys.yaml"}},
	{name: "schema apply", target: clirun.Ptah, wantExit: 2, prefix: "error: ",
		args: []string{"schema", "apply", "--db-url", "sqlite://target.db", "--schema-file", "table.yaml", "--schema-file", "keys.yaml", "--dry-run"}},
	{name: "migrations plan", target: clirun.Ptah, wantExit: 2, prefix: "error: ",
		args: []string{"migrations", "plan", "--db-url", "sqlite://target.db", "--schema-file", "table.yaml", "--schema-file", "keys.yaml"}},
	{name: "migrations generate", target: clirun.Ptah, wantExit: 2, prefix: "error: ",
		args: []string{"migrations", "generate", "--db-url", "sqlite://target.db", "--schema-file", "table.yaml", "--schema-file", "keys.yaml", "--migrations-dir", "migrations"}},
	{name: "ptah-compat migrate diff", target: clirun.Compat, wantExit: 1, prefix: "Error: load --to schema: ",
		args: []string{"migrate", "diff", "add_t", "--dir", "file://migrations", "--to", "file://table.yaml", "--to", "file://keys.yaml", "--dev-url", "sqlite://dev?mode=memory"}},
}

// runKeyFault runs args in a directory that holds table.yaml, with the columns
// id and a of the table t, and keys.yaml with the content keys. It returns the
// result and the text of the up migrations the run wrote.
func runKeyFault(c *qt.C, target clirun.Target, args []string, keys string) (result clirun.Result, migrations string) {
	c.Helper()
	root := c.TempDir()
	const table = "tables:\n  t:\n    columns:\n      id: {type: INTEGER, not_null: true}\n      a: {type: TEXT}\n"
	c.Assert(os.WriteFile(filepath.Join(root, "table.yaml"), []byte(table), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "keys.yaml"), []byte(keys), 0o600), qt.IsNil)
	c.Assert(os.Mkdir(filepath.Join(root, "migrations"), 0o700), qt.IsNil)
	result = clirun.Run(c, target, clirun.Options{Dir: root, Env: clirun.WithoutPtahVariables(os.Environ())}, args...)
	written, err := filepath.Glob(filepath.Join(root, "migrations", "*.sql"))
	c.Assert(err, qt.IsNil)
	for _, file := range written {
		content, err := os.ReadFile(file)
		c.Assert(err, qt.IsNil)
		migrations += string(content)
	}
	return result, migrations
}

// TestAKeyOverAnUndeclaredColumnWritesNoDDL_FailurePathE2E names a column no
// source declares in a table's own primary key and in one a second file adds.
// The planners write a table's own key of one column on that column, so without
// the check the planned table has no key and the run exits 0.
func TestAKeyOverAnUndeclaredColumnWritesNoDDL_FailurePathE2E(t *testing.T) {
	faults := []struct {
		name  string
		keys  string
		fault string
	}{
		{name: "the table's own key", keys: "tables:\n  u:\n    primary_key: [nosuch]\n    columns:\n      id: {type: INTEGER}\n",
			fault: `sqlite: primary key: names column "nosuch", which table "u" does not declare`},
		{name: "a key for a table of another file", keys: "tables:\n  t:\n    constraints:\n      p: {type: PRIMARY KEY, columns: [nosuch]}\n",
			fault: `sqlite: primary key "p": names column "nosuch", which table "t" does not declare`},
	}
	for _, run := range keyFaultRuns {
		for _, test := range faults {
			t.Run(run.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)

				result, migrations := runKeyFault(c, run.target, run.args, test.keys)

				comment := qt.Commentf("stdout:\n%s\nstderr:\n%s", result.Stdout, result.Stderr)
				c.Assert(result.ExitCode, qt.Equals, run.wantExit, comment)
				c.Assert(result.Stderr, qt.Contains, run.prefix+test.fault+"\n", comment)
				c.Assert(result.Stdout, qt.Not(qt.Contains), "CREATE TABLE", comment)
				c.Assert(migrations, qt.Equals, "", comment)
			})
		}
	}
}

// TestAKeyOverAColumnOfAnotherSourcePlans_HappyPathE2E is the control: a second
// file adds a key over the columns the first one declares, and every command
// writes it.
func TestAKeyOverAColumnOfAnotherSourcePlans_HappyPathE2E(t *testing.T) {
	const keys = "tables:\n  t:\n    constraints:\n      p: {type: PRIMARY KEY, columns: [id, a]}\n"
	for _, run := range keyFaultRuns {
		t.Run(run.name, func(t *testing.T) {
			c := qt.New(t)

			result, migrations := runKeyFault(c, run.target, run.args, keys)

			comment := qt.Commentf("stdout:\n%s\nstderr:\n%s", result.Stdout, result.Stderr)
			c.Assert(result.ExitCode, qt.Equals, 0, comment)
			c.Assert(result.Stdout+migrations, qt.Contains, `PRIMARY KEY ("id", "a")`, comment)
		})
	}
}
