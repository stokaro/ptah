//go:build integration

package integration_test

import (
	"os"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// compatRebuildRows are SQLite table rebuilds of t (id, c), both columns
// nullable, and the line the shipped ptah-compat prints for each under both
// policies. Each line is the one the community binary v1.4.0 prints for the
// same directory with `migrate lint --dir file://migrations --dev-url
// 'sqlite://dev?mode=memory' --latest 1`, and so is the exit code: the binary
// folds a copy into one change of t only when the copy is named new_t.
var compatRebuildRows = []struct {
	name   string
	change string
	exit   int
	line   string
}{
	{
		name: "a full copy named tmp_t drops t",
		change: "CREATE TABLE tmp_t (id integer, c integer);\n" +
			"INSERT INTO tmp_t (id, c) SELECT id, c FROM t;\n" +
			"DROP TABLE t;\n" +
			"ALTER TABLE tmp_t RENAME TO t;\n",
		exit: 1,
		line: "      -- L3: Dropping table \"t\" https://atlasgo.io/lint/analyzers#DS102\n",
	},
	{
		name: "a copy named tmp_t that leaves c out drops t",
		change: "CREATE TABLE tmp_t (id integer);\n" +
			"INSERT INTO tmp_t (id) SELECT id FROM t;\n" +
			"DROP TABLE t;\n" +
			"ALTER TABLE tmp_t RENAME TO t;\n",
		exit: 1,
		line: "      -- L3: Dropping table \"t\" https://atlasgo.io/lint/analyzers#DS102\n",
	},
	{
		name: "a copy named new_t that leaves c out drops c",
		change: "CREATE TABLE new_t (id integer);\n" +
			"INSERT INTO new_t (id) SELECT id FROM t;\n" +
			"DROP TABLE t;\n" +
			"ALTER TABLE new_t RENAME TO t;\n",
		exit: 1,
		line: "      -- L1: Dropping non-virtual column \"c\" https://atlasgo.io/lint/analyzers#DS103\n",
	},
	{
		name: "a copy named new_t that makes c NOT NULL",
		change: "CREATE TABLE new_t (id integer, c integer NOT NULL);\n" +
			"INSERT INTO new_t (id, c) SELECT id, c FROM t;\n" +
			"DROP TABLE t;\n" +
			"ALTER TABLE new_t RENAME TO t;\n",
		exit: 0,
		line: "    -- data dependent changes detected:\n" +
			"      -- L1: Modifying nullable column \"c\" to non-nullable without default value might fail in\n" +
			"         case it contains NULL values https://atlasgo.io/lint/analyzers#LT101\n",
	},
}

// TestCompatMigrateLintReadsASQLiteRebuildAsTheCommunityBinaryDoesE2E runs each
// rebuild under the default and the strict policy. The dev database is what
// shows c nullable before the rebuild, so the shipped binary's replay is under
// test, not a fixture of the starting state.
func TestCompatMigrateLintReadsASQLiteRebuildAsTheCommunityBinaryDoesE2E(t *testing.T) {
	for _, row := range compatRebuildRows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			dir := changeCountProject(c, map[string]string{"1_t.sql": "CREATE TABLE t (id integer, c integer);\n", "2_change.sql": row.change})
			args := changeCountArgs("sqlite://dev?mode=memory", "1")

			full := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir, Env: clirun.WithoutPtahVariables(os.Environ())}, args...)
			strict := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir, Env: strictEnvironment()}, args...)

			c.Assert(full.ExitCode, qt.Equals, row.exit, qt.Commentf("stdout:\n%s\nstderr:\n%s", full.Stdout, full.Stderr))
			c.Assert(full.Stdout, qt.Contains, row.line)
			c.Assert(strict.ExitCode, qt.Equals, row.exit, qt.Commentf("stdout:\n%s\nstderr:\n%s", strict.Stdout, strict.Stderr))
			c.Assert(strict.Stdout, qt.Contains, row.line)
		})
	}
}
