//go:build integration

package integration_test

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// A diff.skip policy that keeps a database, or a table in one, keeps the
// database of a whole MySQL or MariaDB server. The URL names no database, so
// the comparison plans a DROP DATABASE for every database the desired state
// leaves out (stokaro/ptah#8400).

// diffSkipServerEngines are the servers, each with the name a labeled diff
// block gives its dialect.
var diffSkipServerEngines = []struct {
	name  string
	admin dbtarget.Engine
	label string
}{
	{name: "MySQL", admin: dbtarget.MySQLAdmin, label: "mysql"},
	{name: "MariaDB", admin: dbtarget.MariaDBAdmin, label: "mariadb"},
}

// diffSkipServerSurface is one way of writing a diff.skip setting: the project
// file, its text with the dialect's label and the setting left to fill, and
// the command that reads it, with the server URL left to fill.
type diffSkipServerSurface struct {
	name   string
	target clirun.Target
	file   string
	config func(url, label, setting string) string
	args   func(url string) []string
}

var diffSkipServerSurfaces = []diffSkipServerSurface{
	{
		name:   "atlas.hcl",
		target: clirun.Compat,
		file:   "atlas.hcl",
		config: func(serverURL, _, setting string) string {
			return fmt.Sprintf("env \"l\" {\n  url = %q\n  src = \"file://s.hcl\"\n  diff {\n    skip {\n      %s = true\n    }\n  }\n}\n",
				serverURL, setting)
		},
		args: func(string) []string { return []string{"schema", "apply", "--env", "l", "--auto-approve"} },
	},
	{
		name:   "atlas.hcl labeled block",
		target: clirun.Compat,
		file:   "atlas.hcl",
		config: func(serverURL, label, setting string) string {
			return fmt.Sprintf("env \"l\" {\n  url = %q\n  src = \"file://s.hcl\"\n  diff %q {\n    skip {\n      %s = true\n    }\n  }\n}\n",
				serverURL, label, setting)
		},
		args: func(string) []string { return []string{"schema", "apply", "--env", "l", "--auto-approve"} },
	},
	{
		name:   "ptah.yaml",
		target: clirun.Ptah,
		file:   "ptah.yaml",
		config: func(_, _, setting string) string { return "diff:\n  skip: [" + setting + "]\n" },
		args: func(serverURL string) []string {
			return []string{"schema", "apply", "--db-url", serverURL, "--schema-file", "s.hcl", "--auto-approve"}
		},
	},
}

// diffSkipServer is a whole server whose account sees two databases the
// desired state leaves out: kept, which holds a table with a row, a view and a
// trigger, and code, which holds a view and a procedure and no table. The
// desired state declares app alone, which the server does not hold.
func diffSkipServer(c *qt.C, engine dbtarget.Engine) mysqlServerAccount {
	c.Helper()
	server := newMySQLServerAccount(c, engine, []string{"app", "kept", "code"}, []string{"kept", "code"})
	parsed, err := url.Parse(server.url)
	c.Assert(err, qt.IsNil)
	kept, code := server.names["kept"], server.names["code"]
	// The account drops the view and reads the routine body only as their
	// definer.
	definer := " DEFINER = '" + parsed.User.Username() + "'@'%' "
	for _, statement := range []string{
		"CREATE TABLE `" + kept + "`.orders (id INT NOT NULL PRIMARY KEY, total INT)",
		"INSERT INTO `" + kept + "`.orders VALUES (1, 10)",
		"CREATE" + definer + "VIEW `" + kept + "`.v AS SELECT id FROM `" + kept + "`.orders",
		"CREATE TRIGGER `" + kept + "`.trg BEFORE INSERT ON `" + kept + "`.orders FOR EACH ROW SET NEW.total = 1",
		"CREATE" + definer + "VIEW `" + code + "`.v AS SELECT 1 AS a",
		"CREATE" + definer + "PROCEDURE `" + code + "`.p() SELECT 1",
	} {
		_, err := server.admin.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	return server
}

// applyDiffSkipServer writes the project of surface with setting, and applies
// it to server from the directory that holds it, with the flags extra.
func applyDiffSkipServer(
	c *qt.C,
	server mysqlServerAccount,
	surface diffSkipServerSurface,
	label, setting string,
	extra ...string,
) clirun.Result {
	c.Helper()
	dir := c.TempDir()
	app := server.names["app"]
	desired := fmt.Sprintf("schema %q {}\ntable \"t\" {\n  schema = schema.%s\n  column \"id\" {\n    null = false\n    type = int\n  }\n  primary_key {\n    columns = [column.id]\n  }\n}\n",
		app, app)
	c.Assert(os.WriteFile(filepath.Join(dir, "s.hcl"), []byte(desired), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, surface.file), []byte(surface.config(server.url, label, setting)), 0o600), qt.IsNil)
	return clirun.Run(c, surface.target, clirun.Options{Dir: dir}, append(surface.args(server.url), extra...)...)
}

// keptObjects counts the views, triggers and routines the two databases the
// desired state leaves out still hold.
func keptObjects(c *qt.C, server mysqlServerAccount) int {
	c.Helper()
	var objects int
	err := server.admin.QueryRowContext(c.Context(), `
		SELECT (SELECT COUNT(*) FROM information_schema.VIEWS WHERE TABLE_SCHEMA IN (?, ?))
		     + (SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA IN (?, ?))
		     + (SELECT COUNT(*) FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA IN (?, ?))`,
		server.names["kept"], server.names["code"], server.names["kept"], server.names["code"],
		server.names["kept"], server.names["code"]).Scan(&objects)
	c.Assert(err, qt.IsNil)
	return objects
}

// keptRows counts the rows of the table of kept.
func keptRows(c *qt.C, server mysqlServerAccount) int {
	c.Helper()
	var rows int
	err := server.admin.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM `"+server.names["kept"]+"`.orders").Scan(&rows)
	c.Assert(err, qt.IsNil)
	return rows
}

// TestSchemaApplyHonorsDropSchemaSkipOnAMySQLServerE2E keeps every database
// the desired state leaves out, with everything in it.
func TestSchemaApplyHonorsDropSchemaSkipOnAMySQLServerE2E(t *testing.T) {
	for _, engine := range diffSkipServerEngines {
		for _, surface := range diffSkipServerSurfaces {
			t.Run(engine.name+"/"+surface.name, func(t *testing.T) {
				c := qt.New(t)
				server := diffSkipServer(c, engine.admin)

				result := applyDiffSkipServer(c, server, surface, engine.label, "drop_schema")

				report := qt.Commentf("stdout:\n%s\nstderr:\n%s", result.Stdout, result.Stderr)
				c.Assert(result.ExitCode, qt.Equals, 0, report)
				for _, role := range []string{"kept", "code"} {
					c.Assert(result.Stdout, qt.Contains, "SKIP: DROP SCHEMA of "+server.names[role]+
						" omitted by diff policy (skip: drop_schema)", report)
					c.Assert(server.exists(c, role), qt.IsTrue, report)
				}
				c.Assert(result.Stdout, qt.Not(qt.Contains), "DROP DATABASE", report)
				c.Assert(server.tables(c, "app"), qt.Equals, "t", report)
				c.Assert(server.tables(c, "kept"), qt.Equals, "orders,v", report)
				c.Assert(keptRows(c, server), qt.Equals, 1, report)
				c.Assert(keptObjects(c, server), qt.Equals, 4, report)
			})
		}
	}
}

// TestSchemaApplyHonorsDropTableSkipOnAMySQLServerE2E keeps the database that
// holds a table the policy keeps, and drops the one that holds none, as the
// setting does not speak of it.
func TestSchemaApplyHonorsDropTableSkipOnAMySQLServerE2E(t *testing.T) {
	for _, engine := range diffSkipServerEngines {
		for _, surface := range diffSkipServerSurfaces {
			t.Run(engine.name+"/"+surface.name, func(t *testing.T) {
				c := qt.New(t)
				server := diffSkipServer(c, engine.admin)

				result := applyDiffSkipServer(c, server, surface, engine.label, "drop_table")

				report := qt.Commentf("stdout:\n%s\nstderr:\n%s", result.Stdout, result.Stderr)
				c.Assert(result.ExitCode, qt.Equals, 0, report)
				c.Assert(result.Stdout, qt.Contains, "SKIP: DROP TABLE of "+server.names["kept"]+
					".orders omitted by diff policy (skip: drop_table)", report)
				c.Assert(result.Stdout, qt.Contains, "SKIP: DROP SCHEMA of "+server.names["kept"]+
					" omitted by diff policy (skip: drop_table)", report)
				c.Assert(server.exists(c, "kept"), qt.IsTrue, report)
				c.Assert(server.exists(c, "code"), qt.IsFalse, report)
				c.Assert(keptRows(c, server), qt.Equals, 1, report)
				c.Assert(server.tables(c, "app"), qt.Equals, "t", report)
			})
		}
	}
}

// TestSchemaApplyDropSchemaSkipBesideAnExcludedTableE2E excludes the table of
// kept. The selection blocks the drop of that database, and the policy plans
// none, so the run goes on rather than being refused.
func TestSchemaApplyDropSchemaSkipBesideAnExcludedTableE2E(t *testing.T) {
	for _, engine := range diffSkipServerEngines {
		for _, surface := range diffSkipServerSurfaces {
			t.Run(engine.name+"/"+surface.name, func(t *testing.T) {
				c := qt.New(t)
				server := diffSkipServer(c, engine.admin)

				result := applyDiffSkipServer(c, server, surface, engine.label, "drop_schema",
					"--exclude", server.names["kept"]+".orders")

				report := qt.Commentf("stdout:\n%s\nstderr:\n%s", result.Stdout, result.Stderr)
				c.Assert(result.ExitCode, qt.Equals, 0, report)
				c.Assert(result.Stdout, qt.Contains, "SKIP: DROP SCHEMA of "+server.names["kept"]+
					" omitted by diff policy (skip: drop_schema)", report)
				c.Assert(result.Stdout, qt.Not(qt.Contains), "DROP DATABASE", report)
				c.Assert(server.tables(c, "app"), qt.Equals, "t", report)
				c.Assert(keptRows(c, server), qt.Equals, 1, report)
				c.Assert(keptObjects(c, server), qt.Equals, 4, report)
			})
		}
	}
}
