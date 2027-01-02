//go:build integration

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// undeclaredObjects are a settings profile, a named collection and a role only
// the profile names. Neither a schema file nor a migration of the test names
// them.
var undeclaredObjects = []string{
	"CREATE ROLE %s_role",
	"CREATE SETTINGS PROFILE %s_profile SETTINGS max_threads = 3 TO %s_role",
	"CREATE NAMED COLLECTION %s_collection AS host = 'h', password = 'Undeclared5ecret'",
}

var undeclaredDrops = []string{
	"DROP SETTINGS PROFILE IF EXISTS %s_profile", "DROP NAMED COLLECTION IF EXISTS %s_collection", "DROP ROLE IF EXISTS %s_role",
}

// undeclaredServer creates [undeclaredObjects] on engine under names that begin
// with prefix, and drops them when the test ends.
func undeclaredServer(c *qt.C, engine dbtarget.Engine, prefix string) {
	c.Helper()
	admin := connectDevDialect(c, dbtarget.URL(c, engine))
	dropAfter(c, admin, strings.Split(strings.ReplaceAll(strings.Join(undeclaredDrops, "\n"), "%s", prefix), "\n")...)
	for _, statement := range undeclaredObjects {
		rebuildExec(c, admin, strings.ReplaceAll(statement, "%s", prefix))
	}
}

// dropAfter runs statements when the test ends.
func dropAfter(c *qt.C, admin *dbschema.DatabaseConnection, statements ...string) {
	c.Helper()
	c.Cleanup(func() {
		for _, statement := range statements {
			_, err := admin.ExecContext(context.WithoutCancel(c.Context()), statement)
			c.Check(err, qt.IsNil, qt.Commentf("%s", statement))
		}
	})
}

// The accounts of the test. The limited one may do everything in its database
// and may list neither settings profiles nor named collections.
const (
	administrator  = "administrator"
	limitedAccount = "limited"
)

// accountOn is the URL of a new database on engine for account.
func accountOn(c *qt.C, engine dbtarget.Engine, account string) string {
	c.Helper()
	adminURL := dbtarget.URL(c, engine)
	database := createdDevDialectDatabase(c, adminURL, limitedDropDatabase, renameInPath)
	if account == administrator {
		return database
	}
	name := "ptah_" + databaseNameOf(c, database)
	admin := connectDevDialect(c, adminURL)
	dropAfter(c, admin, "DROP USER IF EXISTS "+name)
	rebuildExec(c, admin, append([]string{
		"CREATE USER " + name + " IDENTIFIED BY '" + connectingRolePassword + "'",
		"GRANT ALL ON " + databaseNameOf(c, database) + ".* TO " + name,
		"GRANT SHOW DATABASES, SHOW TABLES ON *.* TO " + name,
		"GRANT SELECT ON system.merge_tree_settings TO " + name,
	}, catalogGrants(name)...)...)
	return connectedAs(c, database, name)
}

// undeclaredRun is what a command of the test is given.
type undeclaredRun struct {
	target, unversioned, dev string
	native, atlas, schema    string
}

// undeclaredCommands simulate a plan on a dev database, replay a history there,
// or read a file through one. The ones that change the target or its history
// come last.
var undeclaredCommands = []struct {
	name   string
	binary clirun.Target
	args   func(run undeclaredRun) []string
}{
	{"migrations checkpoint", clirun.Ptah, func(run undeclaredRun) []string {
		return []string{"migrations", "checkpoint", "--migrations-dir", run.native, "--shadow-db", run.dev, "--dry-run"}
	}},
	{"migrations drift", clirun.Ptah, func(run undeclaredRun) []string {
		return []string{"migrations", "drift", "--db-url", run.target, "--migrations-dir", run.native, "--shadow-db", run.dev}
	}},
	{"migrations up with the drift check", clirun.Ptah, func(run undeclaredRun) []string {
		return []string{"migrations", "up", "--db-url", run.target, "--migrations-dir", run.native, "--check-drift", "--shadow-db", run.dev}
	}},
	{"migrations baseline", clirun.Ptah, func(run undeclaredRun) []string {
		return []string{"migrations", "baseline", "--db-url", run.unversioned, "--migrations-dir", run.native, "--shadow-db", run.dev}
	}},
	{"schema diff to a directory", clirun.Ptah, func(run undeclaredRun) []string {
		return []string{"schema", "diff", "--from", run.target, "--to", "file://" + filepath.ToSlash(run.atlas), "--dev-url", run.dev}
	}},
	{"schema inspect of a directory", clirun.Ptah, func(run undeclaredRun) []string {
		return []string{"schema", "inspect", "--migrations-dir", run.atlas, "--dev-url", run.dev, "--format", "sql"}
	}},
	{"schema inspect of a file", clirun.Ptah, func(run undeclaredRun) []string {
		return []string{"schema", "inspect", "--schema-file", run.schema, "--dev-url", run.dev, "--format", "sql"}
	}},
	{"schema plan", clirun.Compat, func(run undeclaredRun) []string {
		return []string{"schema", "plan", "--from", run.target, "--to", "file://" + filepath.ToSlash(run.schema), "--dev-url", run.dev, "--save", "--name", "wider"}
	}},
	{"schema plan validate", clirun.Compat, func(run undeclaredRun) []string {
		return []string{"schema", "plan", "validate", "--file", "file://wider.plan.hcl", "--from", run.target, "--to", "file://" + filepath.ToSlash(run.schema), "--dev-url", run.dev}
	}},
	{"migrate diff", clirun.Compat, func(run undeclaredRun) []string {
		return []string{"migrate", "diff", "wider", "--dir", "file://" + filepath.ToSlash(run.atlas), "--to", "file://" + filepath.ToSlash(run.schema), "--dev-url", run.dev}
	}},
	{"migrations generate from a replay", clirun.Ptah, func(run undeclaredRun) []string {
		return []string{"migrations", "generate", "--migrations-dir", run.native, "--schema-file", run.schema, "--replay", "--dev-url", run.dev, "--name", "wider"}
	}},
	{"migrations generate", clirun.Ptah, func(run undeclaredRun) []string {
		return []string{"migrations", "generate", "--db-url", run.target, "--migrations-dir", filepath.Join(run.native, "generated"), "--schema-file", run.schema, "--name", "wider"}
	}},
	{"schema apply", clirun.Ptah, func(run undeclaredRun) []string {
		return []string{"schema", "apply", "--db-url", run.target, "--schema-file", run.schema, "--dev-url", run.dev, "--auto-approve"}
	}},
}

// TestUndeclaredClickHouseServerObjectsStayOutOfTheDevDatabaseE2E holds a
// settings profile and a named collection that no schema declares and no
// migration writes out of every command that uses a dev database, whatever the
// target's account and the dev server's may list. The target's server and the
// dev server each hold objects of their own. A command that took them for the
// target's schema would create the target's on the dev server, and one that took
// them for what a history built would report the dev server's as drift or write
// them into a file.
func TestUndeclaredClickHouseServerObjectsStayOutOfTheDevDatabaseE2E(t *testing.T) {
	const table = "CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id;\n"
	accounts := []struct{ name, target, dev string }{
		{name: "both accounts list them", target: administrator, dev: administrator},
		{name: "the account of the dev server does not", target: administrator, dev: limitedAccount},
		{name: "the account of the target does not", target: limitedAccount, dev: administrator},
	}
	for _, account := range accounts {
		t.Run(account.name, func(t *testing.T) {
			c := qt.New(t)
			prefix := newServerObjectRun(c, dbtarget.ClickHouse).prefix
			undeclaredServer(c, dbtarget.ClickHouseDropLimit, prefix+"target")
			undeclaredServer(c, dbtarget.ClickHouse, prefix+"dev")
			dir := c.TempDir()
			run := undeclaredRun{
				target:      accountOn(c, dbtarget.ClickHouseDropLimit, account.target),
				unversioned: accountOn(c, dbtarget.ClickHouseDropLimit, account.target),
				dev:         accountOn(c, dbtarget.ClickHouse, account.dev),
				native:      filepath.Join(dir, "native"), atlas: writeHashedAtlasHistory(c, strings.TrimSuffix(table, ";\n")), schema: filepath.Join(dir, "schema.sql"),
			}
			c.Assert(os.MkdirAll(filepath.Join(run.native, "generated"), 0o755), qt.IsNil)
			for name, body := range map[string]string{
				filepath.Join(run.native, "0000000001_t.up.sql"): table, filepath.Join(run.native, "0000000001_t.down.sql"): "DROP TABLE t;\n",
				run.schema: "CREATE TABLE t (id UInt64, s String) ENGINE = MergeTree ORDER BY id;\n",
			} {
				c.Assert(os.WriteFile(name, []byte(body), 0o600), qt.IsNil)
			}
			hashed := runPtahIn(c, "migrations", "hash", "--migrations-dir", run.native)
			c.Assert(hashed.ExitCode, qt.Equals, 0, historyComment(hashed))
			applied := runPtahIn(c, "migrations", "up", "--db-url", run.target, "--migrations-dir", run.native)
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			rebuildExec(c, connectDevDialect(c, run.unversioned), strings.TrimSuffix(table, ";\n"))

			for _, command := range undeclaredCommands {
				got := clirun.Run(c, command.binary, clirun.Options{Dir: dir}, command.args(run)...)

				c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", command.name, got.Stderr))
				c.Assert(got.Stdout, qt.Not(qt.Contains), prefix+"dev", qt.Commentf("%s", command.name))
				c.Assert(withoutUnmanagedNotes(got.Stdout), qt.Not(qt.Contains), prefix+"target", qt.Commentf("%s", command.name))
			}

			written := filesBelow(c, run.atlas, "") + filesBelow(c, dir, "")
			c.Assert(written, qt.Contains, "ADD COLUMN")
			c.Assert(written, qt.Not(qt.Contains), prefix)
			held := "SELECT name FROM system.settings_profiles WHERE startsWith(name, '" + prefix + "') UNION ALL " +
				"SELECT name FROM system.named_collections WHERE startsWith(name, '" + prefix + "')"
			c.Assert(catalogReadBack(c, dbtarget.URL(c, dbtarget.ClickHouse), []string{held}), qt.DeepEquals, [][]string{{prefix + "dev_collection", prefix + "dev_profile"}})
			c.Assert(catalogReadBack(c, dbtarget.URL(c, dbtarget.ClickHouseDropLimit), []string{held}), qt.DeepEquals,
				[][]string{{prefix + "target_collection", prefix + "target_profile"}})
		})
	}
}

// withoutUnmanagedNotes is text without the lines that report an object of the
// target the schema does not declare.
func withoutUnmanagedNotes(text string) string {
	var kept strings.Builder
	for line := range strings.Lines(text) {
		if !strings.HasPrefix(line, "UNMANAGED: ") {
			kept.WriteString(line)
		}
	}
	return kept.String()
}
