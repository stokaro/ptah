//go:build integration

package integration_test

import (
	"context"
	neturl "net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/clirun"
)

// policyScopeHeader is the header line a read that left the row policies out
// by its own selection writes: outside the run's scope, configured by it.
const policyScopeHeader = "ptah:not-described policy reason=outside-scope provenance=configured"

// policyReaderUser creates a user that may read the schema of the database
// the connection uses and list its row policies, drops it when the test ends,
// and returns its name and the URL that connects as it. It sees the policies
// an account refused system.row_policies does not, and the server's query log
// names it alone, so a count of its queries is not disturbed by another test
// on the same server. It may read system.data_skipping_indices, as
// [unreadPoliciesUser] may.
func policyReaderUser(c *qt.C, url string, conn *dbschema.DatabaseConnection) (user, userURL string) {
	c.Helper()
	database := conn.Info().Schema
	name := "ptah_policies_" + database
	rebuildExec(c, conn,
		"CREATE USER "+name+" IDENTIFIED BY 'policies'",
		"GRANT SELECT, SHOW TABLES, SHOW COLUMNS, SHOW ROW POLICIES ON "+database+".* TO "+name,
		"GRANT SELECT ON system.data_skipping_indices TO "+name)
	c.Cleanup(func() {
		_, err := conn.ExecContext(context.WithoutCancel(c.Context()), "DROP USER IF EXISTS "+name)
		c.Check(err, qt.IsNil)
	})
	parsed, err := neturl.Parse(url)
	c.Assert(err, qt.IsNil)
	parsed.User = neturl.UserPassword(name, "policies")
	return name, parsed.String()
}

// rowPolicyCatalogQueries counts the queries user sent to system.row_policies
// that the server's query log records as started or refused before they
// started, after the server writes its pending log entries.
func rowPolicyCatalogQueries(c *qt.C, conn *dbschema.DatabaseConnection, user string) int {
	c.Helper()
	rebuildExec(c, conn, "SYSTEM FLUSH LOGS")
	var count uint64
	c.Assert(conn.QueryRowContext(c.Context(),
		"SELECT count() FROM system.query_log WHERE user = '"+user+"' "+
			"AND type IN ('QueryStart', 'ExceptionBeforeStart') AND positionCaseInsensitive(query, 'system.row_policies') > 0",
	).Scan(&count), qt.IsNil)
	return int(count)
}

// policyScopeRun is one way to leave the row policies out of `schema inspect`:
// the arguments, which select env "tables" of the project file, the schema
// block that env carries, and the file the document is saved to, named for its
// format.
type policyScopeRun struct {
	name   string
	target clirun.Target
	args   []string
	schema string
	file   string
}

// clickHouseModeBlock is an env schema block that leaves the ClickHouse row
// policies out.
const clickHouseModeBlock = "  schema {\n    mode \"clickhouse\" {\n      policies = false\n    }\n  }\n"

// policyScopeRuns are the native selectors, the native atlas.hcl block and the
// same block on the compatibility surface, each writing SQL and HCL.
func policyScopeRuns() []policyScopeRun {
	native := []string{"schema", "inspect", "--config", "atlas.hcl", "--env", "tables"}
	sql := append(slices.Clone(native), "--format", "sql")
	compat := []string{"schema", "inspect", "--config", "file://atlas.hcl", "--env", "tables"}
	return []policyScopeRun{
		{name: "every policy", target: clirun.Ptah, args: append(slices.Clone(sql), "--exclude", "*[type=policy]"), file: "schema.sql"},
		{name: "every ClickHouse row policy", target: clirun.Ptah, args: append(slices.Clone(sql), "--exclude", "[type=row_policy]"), file: "schema.sql"},
		{name: "every policy as HCL", target: clirun.Ptah, args: append(slices.Clone(native), "--exclude", "*[type=policy]"), file: "schema.hcl"},
		{name: "atlas.hcl on ptah", target: clirun.Ptah, args: sql, schema: clickHouseModeBlock, file: "schema.sql"},
		{name: "atlas.hcl on ptah as HCL", target: clirun.Ptah, args: native, schema: clickHouseModeBlock, file: "schema.hcl"},
		{
			name: "atlas.hcl on ptah-compat", target: clirun.Compat, schema: clickHouseModeBlock, file: "schema.sql",
			args: append(slices.Clone(compat), "--format", "{{ sql . }}"),
		},
		{name: "atlas.hcl on ptah-compat as HCL", target: clirun.Compat, args: compat, schema: clickHouseModeBlock, file: "schema.hcl"},
	}
}

// writeTablesProject writes an atlas.hcl whose env "tables" connects with url
// and carries schema.
func writeTablesProject(c *qt.C, dir, url, schema string) {
	c.Helper()
	project := "env \"tables\" {\n  url = " + strconv.Quote(url) + "\n" + schema + "}\n"
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), []byte(project), 0o600), qt.IsNil)
}

// TestClickHouseRowPolicyScope_LeavesTheCatalogUnreadE2E leaves the row
// policies out of `schema inspect` with each selector and with the atlas.hcl
// block on both binaries, in SQL and in HCL, as an account that may list them
// and as one refused system.row_policies, on a database that holds a policy.
// No run sends a query to system.row_policies, as the server's query log
// counts them for that account, and none says its selector matched nothing.
// Each document records the policies as left out by the selection, and a
// drift check from it, run by the account that sees the policy, finds nothing
// to drop.
func TestClickHouseRowPolicyScope_LeavesTheCatalogUnreadE2E(t *testing.T) {
	for _, server := range clickHouseServers(qt.New(t)) {
		for _, run := range policyScopeRuns() {
			t.Run(server.name+"/"+run.name, func(t *testing.T) {
				c := qt.New(t)
				adminURL, conn := outlivedDatabase(c, server.url, "tenant ON t")
				rebuildExec(c, conn,
					"CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id",
					"CREATE ROW POLICY tenant ON t USING id > 0 TO ALL",
				)
				policyUser, policyURL := policyReaderUser(c, adminURL, conn)
				refusedURL := unreadPoliciesUser(c, adminURL, conn)
				refusedUser := "ptah_unread_" + conn.Info().Schema
				accounts := []struct{ user, url string }{{user: policyUser, url: policyURL}, {user: refusedUser, url: refusedURL}}
				for _, account := range accounts {
					dir := c.TempDir()
					writeTablesProject(c, dir, account.url, run.schema)
					before := rowPolicyCatalogQueries(c, conn, account.user)

					got := clirun.Run(c, run.target, clirun.Options{Dir: dir, Env: clirun.WithoutPtahVariables(os.Environ())}, run.args...)

					c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("%s\nstdout:\n%s\nstderr:\n%s", account.user, got.Stdout, got.Stderr))
					c.Assert(rowPolicyCatalogQueries(c, conn, account.user), qt.Equals, before)
					c.Assert(got.Stderr, qt.Not(qt.Contains), "matched no objects")
					c.Assert(got.Stdout, qt.Contains, policyScopeHeader)
					c.Assert(got.Stdout, qt.Not(qt.Contains), "ROW POLICY")
					c.Assert(got.Stdout, qt.Not(qt.Contains), "row_policy")
					c.Assert(os.WriteFile(filepath.Join(dir, run.file), []byte(got.Stdout), 0o600), qt.IsNil)
					drift := outlivedRun(c, dir, "schema", "drift", "--schema-file", run.file, "--db-url", policyURL)
					c.Assert(drift.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", drift.Stdout, drift.Stderr))
				}
			})
		}
	}
}

// TestClickHouseRowPolicyScope_ControlReadsTheCatalogE2E is the control: the
// same inspection with no scope. The account that may list the policies
// sends its query to system.row_policies and the document declares the
// policy; the refused account sends it too, and its document records the
// refusal instead. A selector that names one policy keeps the read, since a
// read that skipped the catalog could not say which policy that is.
func TestClickHouseRowPolicyScope_ControlReadsTheCatalogE2E(t *testing.T) {
	for _, server := range clickHouseServers(qt.New(t)) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL, conn := outlivedDatabase(c, server.url, "tenant ON t")
			rebuildExec(c, conn,
				"CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id",
				"CREATE ROW POLICY tenant ON t USING id > 0 TO ALL",
			)
			policyUser, policyURL := policyReaderUser(c, adminURL, conn)
			refusedURL := unreadPoliciesUser(c, adminURL, conn)
			refusedUser := "ptah_unread_" + conn.Info().Schema
			dir := c.TempDir()

			before := rowPolicyCatalogQueries(c, conn, policyUser)
			read := outlivedRun(c, dir, "schema", "inspect", "--format", "sql", "--db-url", policyURL)
			c.Assert(read.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", read.Stdout, read.Stderr))
			c.Assert(rowPolicyCatalogQueries(c, conn, policyUser), qt.Equals, before+1)
			c.Assert(read.Stdout, qt.Contains, "CREATE ROW POLICY")
			c.Assert(read.Stdout, qt.Not(qt.Contains), "ptah:not-described policy")

			named := outlivedRun(c, dir, "schema", "inspect", "--format", "sql", "--exclude", "t.tenant[type=policy]", "--db-url", policyURL)
			c.Assert(named.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", named.Stdout, named.Stderr))
			c.Assert(rowPolicyCatalogQueries(c, conn, policyUser), qt.Equals, before+2)
			c.Assert(named.Stdout, qt.Not(qt.Contains), "ROW POLICY")

			before = rowPolicyCatalogQueries(c, conn, refusedUser)
			refused := outlivedRun(c, dir, "schema", "inspect", "--format", "sql", "--db-url", refusedURL)
			c.Assert(refused.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", refused.Stdout, refused.Stderr))
			c.Assert(rowPolicyCatalogQueries(c, conn, refusedUser), qt.Equals, before+1)
			c.Assert(refused.Stdout, qt.Contains, "ptah:not-described policy reason=not-inspected provenance=observed")
		})
	}
}
