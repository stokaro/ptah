//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// A server started with lower_case_table_names=1 holds one database for the
// names Sales and sales. A selection that keeps one spelling and leaves out the
// other makes the plan drop what the document declares: `schema apply
// --schemas sales` for a document declaring the database as Sales keeps the
// held database, leaves the declared one out, and plans DROP DATABASE
// (stokaro/ptah#6785). Each test reads the database back after the apply.

// foldedScopeServers are the servers that fold names, one per release line a
// cell certifies, each reached through a URL naming no database.
var foldedScopeServers = []struct {
	name   string
	server dbtarget.Engine
}{
	{name: "MySQL 8.4", server: dbtarget.MySQL84FoldedServer},
	{name: "MySQL 26.10", server: dbtarget.MySQLFoldedServer},
	{name: "MariaDB 11.8", server: dbtarget.MariaDB118FoldedServer},
	{name: "MariaDB 12.3", server: dbtarget.MariaDBFoldedServer},
}

// exactScopeServers keep names apart by case, and are the control.
var exactScopeServers = []struct {
	name   string
	server dbtarget.Engine
}{
	{name: "MySQL", server: dbtarget.MySQLDevServer},
	{name: "MariaDB", server: dbtarget.MariaDBDevServer},
}

// scopeHistory is what the held database holds: t and u, one row each.
const scopeHistory = "CREATE TABLE t (id INT NOT NULL PRIMARY KEY);\nCREATE TABLE u (id INT NOT NULL PRIMARY KEY);\n" +
	"INSERT INTO t (id) VALUES (1);\nINSERT INTO u (id) VALUES (1);\n"

// scopeSchema declares the database %[1]s with t and u.
const scopeSchema = "CREATE DATABASE `%[1]s`;\n" +
	"CREATE TABLE `%[1]s`.`t` (`id` int NOT NULL, PRIMARY KEY (`id`));\n" +
	"CREATE TABLE `%[1]s`.`u` (`id` int NOT NULL, PRIMARY KEY (`id`));\n"

// scopeHCL declares the database %[1]s with t and u in Atlas HCL, which
// ptah-compat reads without a dev database.
const scopeHCL = `schema "%[1]s" {}
table "t" {
  schema = schema.%[1]s
  column "id" {
    type = int
  }
  primary_key {
    columns = [column.id]
  }
}
table "u" {
  schema = schema.%[1]s
  column "id" {
    type = int
  }
  primary_key {
    columns = [column.id]
  }
}
`

// scopeTables declares t, and u in upper case, for a URL naming the database.
const scopeTables = "CREATE TABLE `t` (`id` int NOT NULL, PRIMARY KEY (`id`));\n" +
	"CREATE TABLE `U` (`id` int NOT NULL, PRIMARY KEY (`id`));\n"

// scopeTableT declares t alone, for a URL naming the database: a plan that
// does not leave u out drops it.
const scopeTableT = "CREATE TABLE `t` (`id` int NOT NULL, PRIMARY KEY (`id`));\n"

// scopeRun is a database the server holds under a lower-case name and a
// schema file that declares it in upper case.
type scopeRun struct {
	scratch  mysqlScratch
	held     string
	heldURL  string
	declared string
	schema   string
}

// newScopeRun builds the held database on server, after asserting that the
// server's lower_case_table_names is folding.
func newScopeRun(c *qt.C, server dbtarget.Engine, folding int) scopeRun {
	c.Helper()
	scratch := newMySQLFamilyScratch(c, server)
	var setting int
	c.Assert(scratch.admin.QueryRowContext(c.Context(), "SELECT @@lower_case_table_names").Scan(&setting), qt.IsNil)
	c.Assert(setting, qt.Equals, folding)
	held, heldURL := scratch.builtAs(c, "scope", scopeHistory)
	run := scopeRun{
		scratch: scratch, held: held, heldURL: heldURL, declared: strings.ToUpper(held),
		schema: filepath.Join(c.TempDir(), "schema.sql"),
	}
	c.Assert(os.WriteFile(run.schema, fmt.Appendf(nil, scopeSchema, run.declared), 0o600), qt.IsNil)
	c.Cleanup(func() { dropMySQLDatabase(c, context.Background(), scratch.admin, run.declared) })
	return run
}

// args is selectors with <db> standing for the held name and <DB> for the
// declared one.
func (r scopeRun) args(selectors ...string) []string {
	spelled := make([]string, len(selectors))
	for i, selector := range selectors {
		spelled[i] = strings.NewReplacer("<db>", r.held, "<DB>", r.declared).Replace(selector)
	}
	return spelled
}

// apply runs `ptah schema apply` for the whole server with selectors.
func (r scopeRun) apply(c *qt.C, selectors ...string) clirun.Result {
	c.Helper()
	args := append([]string{"schema", "apply", "--db-url", r.scratch.adminURL, "--schema-file", r.schema, "--auto-approve"},
		r.args(selectors...)...)
	return clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute}, args...)
}

// file writes body to a new file and returns its path.
func (r scopeRun) file(c *qt.C, name, body string) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), name)
	c.Assert(os.WriteFile(path, []byte(body), 0o600), qt.IsNil)
	return path
}

// rows is each table the database holds, with its row count, in name order,
// and empty for a database the server does not hold.
func (r scopeRun) rows(c *qt.C, database string) []string {
	c.Helper()
	tables, err := r.scratch.admin.QueryContext(c.Context(), `
		SELECT TABLE_NAME FROM information_schema.TABLES
		WHERE CAST(TABLE_SCHEMA AS BINARY) = CAST(? AS BINARY) ORDER BY TABLE_NAME`, database)
	c.Assert(err, qt.IsNil)
	var names []string
	for tables.Next() {
		var name string
		c.Assert(tables.Scan(&name), qt.IsNil)
		names = append(names, name)
	}
	c.Assert(tables.Err(), qt.IsNil)
	c.Assert(tables.Close(), qt.IsNil)
	held := make([]string, 0, len(names))
	for _, name := range names {
		var count int
		// #nosec G202 -- the database and the table are names this test created.
		c.Assert(r.scratch.admin.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM `"+database+"`.`"+name+"`").Scan(&count), qt.IsNil)
		held = append(held, fmt.Sprintf("%s:%d", name, count))
	}
	return held
}

// databasesOf is which of the run's two names the server holds a database
// under, in byte order.
func (r scopeRun) databasesOf(c *qt.C) []string {
	c.Helper()
	held, err := r.scratch.admin.QueryContext(c.Context(), `
		SELECT SCHEMA_NAME FROM information_schema.SCHEMATA
		WHERE CAST(SCHEMA_NAME AS BINARY) IN (CAST(? AS BINARY), CAST(? AS BINARY))
		ORDER BY CAST(SCHEMA_NAME AS BINARY)`, r.held, r.declared)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(held.Close(), qt.IsNil) }()
	var names []string
	for held.Next() {
		var name string
		c.Assert(held.Scan(&name), qt.IsNil)
		names = append(names, name)
	}
	c.Assert(held.Err(), qt.IsNil)
	return names
}

// On a server that folds names, a selection spelled either way keeps both
// sides of the database: the apply plans nothing, and t and u keep their rows.
// An --include or --exclude pattern meets a name as the server reads it, in
// any letter case (stokaro/ptah#6854).
//
// An --exclude alone leaves every other database on the server in scope, and
// the file declares none of them, so an exclusion is run inside --schemas: the
// servers are shared with other tests.
func TestSchemaApplyMySQLFamilyFoldedScopeE2E_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		selectors []string
	}{
		{name: "--schemas as the server holds it", selectors: []string{"--schemas", "<db>"}},
		{name: "--schemas as the document spells it", selectors: []string{"--schemas", "<DB>"}},
		{name: "--schemas in both spellings", selectors: []string{"--schemas", "<db>,<DB>"}},
		{name: "--include a table as the server holds it", selectors: []string{"--include", "<db>.t"}},
		{name: "--exclude a table as the server holds it", selectors: []string{"--schemas", "<db>", "--exclude", "<db>.u"}},
		{name: "--include a table as the document spells it", selectors: []string{"--include", "<DB>.T"}},
		{name: "--exclude a table as the document spells it", selectors: []string{"--schemas", "<db>", "--exclude", "<DB>.u"}},
		{name: "--exclude a table in upper case", selectors: []string{"--schemas", "<db>", "--exclude", "<db>.U"}},
		{name: "--exclude the database as the document spells it", selectors: []string{"--schemas", "<db>", "--exclude", "<DB>"}},
	}
	for _, server := range foldedScopeServers {
		for _, test := range tests {
			t.Run(server.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				run := newScopeRun(c, server.server, 1)

				applied := run.apply(c, test.selectors...)

				c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
				c.Assert(applied.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
				c.Assert(run.rows(c, run.held), qt.DeepEquals, []string{"t:1", "u:1"})
			})
		}
	}
}

// A pattern that names nothing in any letter case is refused, rather than run
// without the protection it asked for.
func TestSchemaApplyMySQLFamilyFoldedScopeE2E_FailurePath(t *testing.T) {
	for _, server := range foldedScopeServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			run := newScopeRun(c, server.server, 1)

			applied := run.apply(c, "--schemas", "<db>", "--exclude", "<DB>.NOTHING")

			c.Assert(applied.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stderr, qt.Contains, fmt.Sprintf(`the --exclude selection matched no objects: "%s.NOTHING"`, run.declared))
			c.Assert(run.rows(c, run.held), qt.DeepEquals, []string{"t:1", "u:1"})
		})
	}
}

// The control: on a server that keeps names apart by case, the declared name
// is another database. `--schemas` spelled as the document spells it creates
// that database, and the held one keeps its rows.
func TestSchemaApplyMySQLFamilyExactScopeE2E_KeepsTwoDatabases(t *testing.T) {
	for _, server := range exactScopeServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			run := newScopeRun(c, server.server, 0)

			applied := run.apply(c, "--schemas", "<DB>")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(run.rows(c, run.held), qt.DeepEquals, []string{"t:1", "u:1"})
			c.Assert(run.rows(c, run.declared), qt.DeepEquals, []string{"t:0", "u:0"})
		})
	}
}

// On a server that keeps names apart by case, a selection of both spellings
// takes two databases: the document declares one and not the other, so the
// plan creates the declared database and drops the held one. The comparison
// records that the server keeps the names apart, and the planner runs the
// pair it refuses on a server that folds them. The pair drops t and u of the
// held database and creates them in the declared one, which is a table moved
// to another schema, so the plan runs only with --recreate-moved-tables.
func TestSchemaApplyMySQLFamilyExactScopeE2E_PlansTheNamesakePair(t *testing.T) {
	for _, server := range exactScopeServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			run := newScopeRun(c, server.server, 0)

			applied := run.apply(c, "--schemas", "<db>,<DB>", "--recreate-moved-tables")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stdout, qt.Contains, "DROP DATABASE `"+run.held+"`;")
			c.Assert(run.databasesOf(c), qt.DeepEquals, []string{run.declared})
			c.Assert(run.rows(c, run.declared), qt.DeepEquals, []string{"t:0", "u:0"})
		})
	}
}

// The control: without --recreate-moved-tables the namesake pair is a table
// moved to another schema, and the plan is refused before it runs. The
// refusal names the table of each database, and the held one keeps its rows.
func TestSchemaApplyMySQLFamilyExactScopeE2E_RefusesTheNamesakePairWithoutRecreate(t *testing.T) {
	for _, server := range exactScopeServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			run := newScopeRun(c, server.server, 0)

			applied := run.apply(c, "--schemas", "<db>,<DB>")

			c.Assert(applied.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stderr, qt.Matches, fmt.Sprintf(`(?s).*table or column dropped and created again: the plan drops table %s\.[tu] and creates table %s\.[tu].*--recreate-moved-tables.*`,
				regexp.QuoteMeta(run.held), regexp.QuoteMeta(run.declared)))
			c.Assert(run.rows(c, run.held), qt.DeepEquals, []string{"t:1", "u:1"})
			c.Assert(run.databasesOf(c), qt.DeepEquals, []string{run.held})
		})
	}
}

// ptah-compat adapts the same selection: `--schema` spelled as the server
// holds the database keeps both sides of it.
func TestSchemaApplyMySQLFamilyFoldedScopeE2E_Compat(t *testing.T) {
	for _, server := range foldedScopeServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			run := newScopeRun(c, server.server, 1)
			document := run.file(c, "schema.hcl", fmt.Sprintf(scopeHCL, run.declared))

			applied := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
				"schema", "apply", "--url", run.scratch.adminURL, "--to", "file://"+filepath.ToSlash(document),
				"--schema", run.held, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stdout, qt.Contains, "Schema is synced, no changes to be made")
			c.Assert(run.rows(c, run.held), qt.DeepEquals, []string{"t:1", "u:1"})
		})
	}
}

// `schema diff` from the server to the file selects the same way, and finds
// nothing to change.
func TestSchemaDiffMySQLFamilyFoldedScopeE2E(t *testing.T) {
	for _, server := range foldedScopeServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			run := newScopeRun(c, server.server, 1)

			diffed := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
				"schema", "diff", "--from", run.scratch.adminURL, "--to", run.schema, "--schemas", run.held)

			c.Assert(diffed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", diffed.Stdout, diffed.Stderr))
			c.Assert(diffed.Stdout, qt.Contains, "No changes found in the visible scope.")
			c.Assert(diffed.Stdout, qt.Not(qt.Contains), "DROP")
		})
	}
}

// scopeSchemaT declares the database %[1]s with t alone.
const scopeSchemaT = "CREATE DATABASE `%[1]s`;\n" +
	"CREATE TABLE `%[1]s`.`t` (`id` int NOT NULL, PRIMARY KEY (`id`));\n"

// An exclusion in upper case keeps u out of a diff from the server to a file
// that declares t alone: no DROP of u.
func TestSchemaDiffMySQLFamilyFoldedExcludeE2E(t *testing.T) {
	for _, server := range foldedScopeServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			run := newScopeRun(c, server.server, 1)
			document := run.file(c, "schema.sql", fmt.Sprintf(scopeSchemaT, run.declared))

			diffed := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
				"schema", "diff", "--from", run.scratch.adminURL, "--to", document, "--schemas", run.held,
				"--exclude", run.declared+".U")

			c.Assert(diffed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", diffed.Stdout, diffed.Stderr))
			c.Assert(diffed.Stdout, qt.Not(qt.Contains), "DROP")
			c.Assert(diffed.Stderr, qt.Not(qt.Contains), "matched no objects")
		})
	}
}

// `ptah-compat schema inspect` leaves out the table an exclusion names in
// upper case.
func TestSchemaInspectMySQLFamilyFoldedExcludeE2E(t *testing.T) {
	for _, server := range foldedScopeServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			run := newScopeRun(c, server.server, 1)

			inspected := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
				"schema", "inspect", "--url", run.heldURL, "--exclude", "U")

			c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", inspected.Stdout, inspected.Stderr))
			c.Assert(inspected.Stdout, qt.Contains, `table "t" {`)
			c.Assert(inspected.Stdout, qt.Not(qt.Contains), `table "u" {`)
			c.Assert(inspected.Stderr, qt.Not(qt.Contains), "matched no objects")
		})
	}
}

// For a URL naming the database, a table selector in either letter case meets
// the table the server holds and the one the file declares in another case:
// `migrations plan` and `migrations generate` find nothing to change, and an
// exclusion in upper case keeps u out of a plan for a file that leaves u out.
func TestMigrationsPlanMySQLFamilyFoldedSelectionE2E_HappyPath(t *testing.T) {
	tests := []struct {
		name, tables string
		selectors    []string
	}{
		{name: "--exclude as the server holds it", tables: scopeTables, selectors: []string{"--exclude", "u"}},
		{name: "--exclude as the file spells it", tables: scopeTables, selectors: []string{"--exclude", "U"}},
		{name: "--include as the file spells it", tables: scopeTables, selectors: []string{"--include", "U"}},
		{name: "--exclude in upper case a table the file leaves out", tables: scopeTableT, selectors: []string{"--exclude", "U"}},
	}
	for _, server := range foldedScopeServers {
		for _, test := range tests {
			t.Run(server.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				run := newScopeRun(c, server.server, 1)
				args := append([]string{"migrations", "plan", "--db-url", run.heldURL, "--schema-file", run.file(c, "tables.sql", test.tables)},
					test.selectors...)

				planned := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute}, args...)

				c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
				c.Assert(planned.Stdout, qt.Contains, "Safety: no executable migration statements")
			})
		}
	}
}

func TestMigrationsGenerateMySQLFamilyFoldedSelectionE2E(t *testing.T) {
	tests := []struct {
		name, tables string
		selectors    []string
	}{
		{name: "--exclude as the server holds it", tables: scopeTables, selectors: []string{"--exclude", "u"}},
		{name: "--exclude as the file spells it", tables: scopeTables, selectors: []string{"--exclude", "U"}},
		{name: "--include as the file spells it", tables: scopeTables, selectors: []string{"--include", "U"}},
		{name: "--exclude in upper case a table the file leaves out", tables: scopeTableT, selectors: []string{"--exclude", "U"}},
	}
	for _, server := range foldedScopeServers {
		for _, test := range tests {
			t.Run(server.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				run := newScopeRun(c, server.server, 1)
				dir := c.TempDir()
				args := append([]string{"migrations", "generate", "--db-url", run.heldURL, "--schema-file", run.file(c, "tables.sql", test.tables),
					"--migrations-dir", dir}, test.selectors...)

				generated := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute}, args...)

				c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
				c.Assert(generated.Stdout, qt.Contains, "no migration files generated")
				entries, err := os.ReadDir(dir)
				c.Assert(err, qt.IsNil)
				c.Assert(entries, qt.HasLen, 0)
			})
		}
	}
}

// An --include that selects nothing in any letter case is refused.
func TestMigrationsPlanMySQLFamilyFoldedSelectionE2E_FailurePath(t *testing.T) {
	for _, server := range foldedScopeServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			run := newScopeRun(c, server.server, 1)

			planned := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
				"migrations", "plan", "--db-url", run.heldURL, "--schema-file", run.file(c, "tables.sql", scopeTables),
				"--include", "NOTHING")

			c.Assert(planned.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
			c.Assert(planned.Stderr, qt.Contains, `the --include selection matched no objects: "NOTHING"`)
			c.Assert(planned.Stdout, qt.Not(qt.Contains), "CREATE TABLE")
		})
	}
}
