//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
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

// A selector that leaves out a whole kind is accepted on a database that holds
// no object of the kind, by the cleanup as by `schema apply`, so one list in
// atlas.hcl serves both. Policies are the kind an engine's owner models.
func TestSchemaCleanExcludeE2E_WholeKind(t *testing.T) {
	c := qt.New(t)
	target := dbtarget.Scratch(c, dbtarget.PostgreSQL)
	conn, err := dbschema.ConnectToDatabase(t.Context(), target)
	c.Assert(err, qt.IsNil)
	t.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
	_, err = conn.ExecContext(t.Context(), "CREATE TABLE t (id integer PRIMARY KEY)")
	c.Assert(err, qt.IsNil)
	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "s.hcl"), []byte(`schema "public" {}
table "t" {
  schema = schema.public
  column "id" {
    type = integer
  }
  primary_key {
    columns = [column.id]
  }
}
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), fmt.Appendf(nil,
		"env \"local\" {\n  url     = %q\n  src     = \"file://s.hcl\"\n  exclude = [\"*[type=policy]\"]\n}\n", target), 0o600), qt.IsNil)
	run := func(args ...string) clirun.Result {
		return clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir, Env: clirun.WithoutPtahVariables(os.Environ()), Timeout: time.Minute}, args...)
	}

	applied := run("schema", "apply", "--env", "local", "--dry-run")
	misspelled := run("schema", "clean", "--env", "local", "--auto-approve", "--exclude", "nosuch[type=policy]")
	cleaned := run("schema", "clean", "--env", "local", "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s", applied.Stderr))
	c.Assert(misspelled.ExitCode, qt.Equals, 1)
	c.Assert(misspelled.Stderr, qt.Contains, `matched no object the cleanup plan drops by name: "nosuch[type=policy]"`)
	c.Assert(cleaned.ExitCode, qt.Equals, 0, qt.Commentf("%s", cleaned.Stderr))
	var tables int
	c.Assert(conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM pg_tables WHERE schemaname = 'public'").Scan(&tables), qt.IsNil)
	c.Assert(tables, qt.Equals, 0)
}

// An index and a constraint are parts of their table, so a list that leaves out
// both kinds for other commands runs a cleanup, which warns once.
func TestSchemaCleanExcludeE2E_PartsOfADroppedTable(t *testing.T) {
	c := qt.New(t)
	target := dbtarget.Scratch(c, dbtarget.PostgreSQL)
	conn, err := dbschema.ConnectToDatabase(t.Context(), target)
	c.Assert(err, qt.IsNil)
	t.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
	_, err = conn.ExecContext(t.Context(), "CREATE TABLE a (id integer PRIMARY KEY, n integer CHECK (n > 0)); CREATE INDEX i ON a (n)")
	c.Assert(err, qt.IsNil)

	cleaned := clirun.Run(c, clirun.Compat, clirun.Options{
		Dir: t.TempDir(), Env: clirun.WithoutPtahVariables(os.Environ()), Timeout: time.Minute,
	}, "schema", "clean", "--url", target, "--auto-approve", "--exclude", "*[type=constraint]", "--exclude", "*[type=index]")

	c.Assert(cleaned.ExitCode, qt.Equals, 0, qt.Commentf("%s", cleaned.Stderr))
	c.Assert(cleaned.Stderr, qt.Contains, "Warning: the --exclude selection leaves out parts of a table, and they go with each table the run drops: "+
		`"*[type=constraint]", "*[type=index]".`+"\n")
	var tables int
	c.Assert(conn.QueryRowContext(t.Context(), "SELECT count(*) FROM pg_tables WHERE schemaname = 'public'").Scan(&tables), qt.IsNil)
	c.Assert(tables, qt.Equals, 0)
}

// ClickHouse keeps a row policy when it drops the table, so a cleanup that
// leaves out every policy runs and the policy stays.
func TestSchemaCleanExcludeE2E_ARowPolicyOutlivesItsTable(t *testing.T) {
	c := qt.New(t)
	for _, server := range clickHouseServers(c) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			url, _ := clickHouseApplyTwice(c, server.url)
			conn := connectDevDialect(c, url)
			var database string
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT currentDatabase()").Scan(&database), qt.IsNil)
			c.Cleanup(func() {
				_, err := conn.ExecContext(context.Background(), "DROP ROW POLICY IF EXISTS tenant_rows ON `"+database+"`.kept")
				c.Check(err, qt.IsNil)
			})
			rebuildExec(c, conn, "CREATE TABLE kept (id Int32) ENGINE = MergeTree ORDER BY id",
				"CREATE ROW POLICY tenant_rows ON kept USING id = 1 TO ALL")

			cleaned := clirun.Run(c, clirun.Compat, clirun.Options{Dir: t.TempDir(), Env: clirun.WithoutPtahVariables(os.Environ())},
				"schema", "clean", "--url", url, "--auto-approve", "--exclude", "*[type=policy]")

			c.Assert(cleaned.ExitCode, qt.Equals, 0, qt.Commentf("%s", cleaned.Stderr))
			var tables, policies int
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT count() FROM system.tables WHERE database = currentDatabase()").Scan(&tables), qt.IsNil)
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT count() FROM system.row_policies WHERE database = currentDatabase()").Scan(&policies), qt.IsNil)
			c.Assert([]int{tables, policies}, qt.DeepEquals, []int{0, 1})
		})
	}
}

// PostgreSQL drops a policy with its table, so a cleanup that leaves out every
// policy and drops the table of one is refused before it drops anything. It
// runs where the table is left out too, and under the opt-out.
func TestSchemaCleanExcludeE2E_WholeKindOnADroppedTable(t *testing.T) {
	c := qt.New(t)
	target := dbtarget.Scratch(c, dbtarget.PostgreSQL)
	conn, err := dbschema.ConnectToDatabase(t.Context(), target)
	c.Assert(err, qt.IsNil)
	t.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
	for _, statement := range []string{
		"CREATE TABLE t (id integer PRIMARY KEY)", "CREATE TABLE w (id integer PRIMARY KEY)",
		"CREATE POLICY p ON t",
	} {
		_, err = conn.ExecContext(t.Context(), statement)
		c.Assert(err, qt.IsNil)
	}
	clean := func(env []string, args ...string) clirun.Result {
		return clirun.Run(c, clirun.Compat, clirun.Options{
			Dir: t.TempDir(), Env: append(clirun.WithoutPtahVariables(os.Environ()), env...), Timeout: time.Minute,
		}, append([]string{"schema", "clean", "--url", target, "--auto-approve", "--exclude", "*[type=policy]"}, args...)...)
	}
	held := func() (tables, policies int) {
		c.Assert(conn.QueryRowContext(t.Context(), "SELECT count(*) FROM pg_tables WHERE schemaname = 'public'").Scan(&tables), qt.IsNil)
		c.Assert(conn.QueryRowContext(t.Context(), "SELECT count(*) FROM pg_policy").Scan(&policies), qt.IsNil)
		return tables, policies
	}

	for _, args := range [][]string{nil, {"--dry-run"}} {
		refused := clean(nil, args...)
		c.Assert(refused.ExitCode, qt.Equals, 1, qt.Commentf("%s", refused.Stdout))
		c.Assert(refused.Stderr, qt.Equals, `Error: the --exclude selection leaves out "*[type=policy]", and policy "p" would go with "public.t", `+
			"which the run drops; exclude the relation to keep it and what it holds, or set PTAH_ATLAS_ALLOW_UNMATCHED_EXCLUDE=1 to drop both\n")
		tables, policies := held()
		c.Assert([]int{tables, policies}, qt.DeepEquals, []int{2, 1})
	}

	narrowed := clean(nil, "--exclude", "t")
	c.Assert(narrowed.ExitCode, qt.Equals, 0, qt.Commentf("%s", narrowed.Stderr))
	tables, policies := held()
	c.Assert([]int{tables, policies}, qt.DeepEquals, []int{1, 1})

	allowed := clean([]string{"PTAH_ATLAS_ALLOW_UNMATCHED_EXCLUDE=1"})
	c.Assert(allowed.ExitCode, qt.Equals, 0, qt.Commentf("%s", allowed.Stderr))
	c.Assert(allowed.Stderr, qt.Contains, `Warning: the --exclude selection leaves out "*[type=policy]", and policy "p" would go with "public.t"`)
	tables, policies = held()
	c.Assert([]int{tables, policies}, qt.DeepEquals, []int{0, 0})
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
