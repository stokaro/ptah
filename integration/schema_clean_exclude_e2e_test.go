//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// `ptah-compat schema clean` drops everything its selection keeps, so an
// --exclude selector that names nothing keeps nothing, and a misspelled one
// drops the table it was written to keep. The cleanup refuses such a selector
// before it drops anything, as `schema apply` does, unless
// PTAH_ATLAS_ALLOW_UNMATCHED_EXCLUDE=1 (stokaro/ptah#6857). On a server that
// folds names, a selector meets a table in any letter case
// (stokaro/ptah#6854). Each test reads the database back.

// clean runs `ptah-compat schema clean` on the run's database with selectors,
// in the environment env, or the test's own when env is nil.
func (r scopeRun) clean(c *qt.C, env []string, selectors ...string) clirun.Result {
	c.Helper()
	args := append([]string{"schema", "clean", "--url", r.heldURL, "--auto-approve"}, selectors...)
	return clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir(), Env: env, Timeout: time.Minute}, args...)
}

// cleanScopeServers are the servers a cleanup runs on, with the
// lower_case_table_names each is started with.
var cleanScopeServers = []struct {
	name    string
	server  dbtarget.Engine
	folding int
}{
	{name: "MySQL", server: dbtarget.MySQLDevServer},
	{name: "MariaDB", server: dbtarget.MariaDBDevServer},
	{name: "MySQL 8.4 folding", server: dbtarget.MySQL84FoldedServer, folding: 1},
	{name: "MariaDB 11.8 folding", server: dbtarget.MariaDB118FoldedServer, folding: 1},
}

// An exclusion that names u keeps u and drops t. On a server that folds names
// the selector names u in upper case too.
func TestSchemaCleanExcludeE2E_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		servers []int
		exclude string
	}{
		{name: "as the server holds it", servers: []int{0, 1, 2, 3}, exclude: "u"},
		{name: "in upper case", servers: []int{2, 3}, exclude: "U"},
	}
	for _, test := range tests {
		for _, index := range test.servers {
			server := cleanScopeServers[index]
			t.Run(server.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				run := newScopeRun(c, server.server, server.folding)

				cleaned := run.clean(c, nil, "--exclude", test.exclude)

				c.Assert(cleaned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", cleaned.Stdout, cleaned.Stderr))
				c.Assert(run.rows(c, run.held), qt.DeepEquals, []string{"u:1"})
			})
		}
	}
}

// The opt-out keeps the permissive treatment: a warning, and the cleanup goes
// on without the protection the selector asked for.
func TestSchemaCleanExcludeE2E_AllowUnmatched(t *testing.T) {
	c := qt.New(t)
	run := newScopeRun(c, dbtarget.MySQLDevServer, 0)

	cleaned := run.clean(c, append(os.Environ(), "PTAH_ATLAS_ALLOW_UNMATCHED_EXCLUDE=1"), "--exclude", "tt")

	c.Assert(cleaned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", cleaned.Stdout, cleaned.Stderr))
	c.Assert(cleaned.Stderr, qt.Contains, `Warning: the --exclude selection matched no object the cleanup plan drops by name: "tt".`)
	c.Assert(run.rows(c, run.held), qt.HasLen, 0)
}

// A selector that names nothing, in any letter case the server reads, is
// refused before anything is dropped, a dry run included.
func TestSchemaCleanExcludeE2E_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "auto-approve", args: []string{"--exclude", "tt"}},
		{name: "dry run", args: []string{"--exclude", "tt", "--dry-run"}},
		{name: "beside a selector that names a table", args: []string{"--exclude", "u", "--exclude", "tt"}},
	}
	for _, server := range cleanScopeServers {
		for _, test := range tests {
			t.Run(server.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				run := newScopeRun(c, server.server, server.folding)

				cleaned := run.clean(c, nil, test.args...)

				c.Assert(cleaned.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", cleaned.Stdout, cleaned.Stderr))
				c.Assert(cleaned.Stderr, qt.Contains, fmt.Sprintf(
					`the --exclude selection matched no object the cleanup plan drops by name: %q; schema clean refuses a selection `+
						`that protects nothing, set %s=1 to keep the permissive behavior`,
					"tt", "PTAH_ATLAS_ALLOW_UNMATCHED_EXCLUDE"))
				c.Assert(cleaned.Stdout, qt.Not(qt.Contains), "DROP")
				c.Assert(run.rows(c, run.held), qt.DeepEquals, []string{"t:1", "u:1"})
			})
		}
	}
}
