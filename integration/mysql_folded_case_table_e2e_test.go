//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// A server that folds names lowers a name by its own case table, which keeps
// ẞ (U+1E9E) and ß apart where Go's strings.ToLower joins them. A selector
// lowered by Go's table meets both tables: `--include ß` keeps ẞ in scope,
// and the cleanup, the diff and the apply drop it as a table the file does not
// declare. Each test reads the database back.

// sharpSHistory is what the held database holds: ß and ẞ, one row each.
const sharpSHistory = "CREATE TABLE `ß` (id INT NOT NULL PRIMARY KEY);\nCREATE TABLE `ẞ` (id INT NOT NULL PRIMARY KEY);\n" +
	"INSERT INTO `ß` (id) VALUES (1);\nINSERT INTO `ẞ` (id) VALUES (1);\n"

// sharpSTables declares ß and w, for a URL naming the database.
const sharpSTables = "CREATE TABLE `ß` (`id` int NOT NULL, PRIMARY KEY (`id`));\n" +
	"CREATE TABLE `w` (`id` int NOT NULL, PRIMARY KEY (`id`));\n"

// newSharpSRun builds the held database on a server that folds names, with
// the file that declares ß and w as its schema.
func newSharpSRun(c *qt.C, index int) scopeRun {
	c.Helper()
	scratch := newMySQLFamilyScratch(c, foldedScopeServers[index].server)
	var setting int
	c.Assert(scratch.admin.QueryRowContext(c.Context(), "SELECT @@lower_case_table_names").Scan(&setting), qt.IsNil)
	c.Assert(setting, qt.Equals, 1)
	held, heldURL := scratch.builtAs(c, "sharp", sharpSHistory)
	run := scopeRun{scratch: scratch, held: held, heldURL: heldURL, schema: filepath.Join(c.TempDir(), "schema.sql")}
	c.Assert(os.WriteFile(run.schema, []byte(sharpSTables), 0o600), qt.IsNil)
	c.Assert(run.rows(c, held), qt.ContentEquals, []string{"ß:1", "ẞ:1"})
	return run
}

func TestSchemaCleanMySQLFamilyFoldedCaseTableE2E(t *testing.T) {
	for index, server := range foldedScopeServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			run := newSharpSRun(c, index)

			cleaned := run.clean(c, nil, "--include", "ß", "--dry-run")

			c.Assert(cleaned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", cleaned.Stdout, cleaned.Stderr))
			c.Assert(cleaned.Stdout, qt.Contains, "`ß`")
			c.Assert(cleaned.Stdout, qt.Not(qt.Contains), "ẞ")
			c.Assert(run.rows(c, run.held), qt.ContentEquals, []string{"ß:1", "ẞ:1"})
		})
	}
}

func TestSchemaDiffMySQLFamilyFoldedCaseTableE2E(t *testing.T) {
	for index, server := range foldedScopeServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			run := newSharpSRun(c, index)

			diffed := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
				"schema", "diff", "--from", run.heldURL, "--to", run.schema, "--include", "ß")

			c.Assert(diffed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", diffed.Stdout, diffed.Stderr))
			c.Assert(diffed.Stdout, qt.Not(qt.Contains), "DROP")
			c.Assert(diffed.Stdout, qt.Not(qt.Contains), "ẞ")
		})
	}
}

func TestSchemaApplyMySQLFamilyFoldedCaseTableE2E(t *testing.T) {
	for index, server := range foldedScopeServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			run := newSharpSRun(c, index)

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
				"schema", "apply", "--db-url", run.heldURL, "--schema-file", run.schema, "--include", "ß", "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(run.rows(c, run.held), qt.ContentEquals, []string{"ß:1", "ẞ:1"})
		})
	}
}
