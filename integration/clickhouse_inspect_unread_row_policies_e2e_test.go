//go:build integration

package integration_test

import (
	"context"
	neturl "net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
)

// unreadPoliciesUser creates a user that may read the schema of the database
// the connection uses and not system.row_policies, as a managed service's
// account often is, drops it when the test ends, and returns the URL that
// connects as it: a user outlives the database. It may read
// system.data_skipping_indices, because a SQL, HCL or DBML document states
// every skipping index and schema inspect refuses one without them.
func unreadPoliciesUser(c *qt.C, url string, conn *dbschema.DatabaseConnection) string {
	c.Helper()
	return limitedUser(c, url, conn, "SELECT, SHOW TABLES, SHOW COLUMNS ON "+conn.Info().Schema+".*", "SELECT ON system.data_skipping_indices")
}

// limitedUser creates a user with the grants, drops it when the test ends, and
// returns the URL that connects as it.
func limitedUser(c *qt.C, url string, conn *dbschema.DatabaseConnection, grants ...string) string {
	c.Helper()
	database := conn.Info().Schema
	name := "ptah_unread_" + database
	rebuildExec(c, conn, "CREATE USER "+name+" IDENTIFIED BY 'unread'")
	for _, grant := range grants {
		rebuildExec(c, conn, "GRANT "+grant+" TO "+name)
	}
	c.Cleanup(func() {
		_, err := conn.ExecContext(context.WithoutCancel(c.Context()), "DROP USER IF EXISTS "+name)
		c.Check(err, qt.IsNil)
	})
	parsed, err := neturl.Parse(url)
	c.Assert(err, qt.IsNil)
	parsed.User = neturl.UserPassword(name, "unread")
	return parsed.String()
}

// withoutPolicyLimit is document with its `ptah:not-described policy` header
// line left out.
func withoutPolicyLimit(document string) string {
	lines := strings.SplitAfter(document, "\n")
	kept := lines[:0]
	for _, line := range lines {
		if !strings.Contains(line, "ptah:not-described policy") {
			kept = append(kept, line)
		}
	}
	return strings.Join(kept, "")
}

// TestClickHouseInspectWithoutRowPolicyAccessE2E inspects a database whose
// table has a CODEC column and a row policy, as an account that may read the
// schema and not system.row_policies. Both HCL and SQL are written, and both
// write the CODEC. Each document records the row policies as not described
// rather than declaring none. A drift check from
// each document, by an account that sees the policy, finds nothing to drop.
// The control removes that header line from the SQL document, and the same
// check then reports the policy's drop as destructive drift.
//
// The account sees neither workload entity catalog either, so on the current
// line, where the server holds workload entities, each document also records
// them as not described. ClickHouse 24.10 holds none, so the read describes
// them completely and neither document carries the record.
func TestClickHouseInspectWithoutRowPolicyAccessE2E(t *testing.T) {
	workloadRecords := map[string]int{"current": 1, "24.10": 0}
	for _, server := range clickHouseServers(qt.New(t)) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL, conn := outlivedDatabase(c, server.url, "tenant ON t")
			rebuildExec(c, conn,
				"CREATE TABLE t (id UInt64, body String CODEC(ZSTD(3))) ENGINE = MergeTree ORDER BY id",
				"CREATE ROW POLICY tenant ON t USING id > 0 TO ALL",
			)
			readerURL := unreadPoliciesUser(c, adminURL, conn)
			dir := c.TempDir()

			hcl := outlivedRun(c, dir, "schema", "inspect", "--format", "hcl", "--db-url", readerURL)
			sql := outlivedRun(c, dir, "schema", "inspect", "--format", "sql", "--db-url", readerURL)

			c.Assert(hcl.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", hcl.Stdout, hcl.Stderr))
			c.Assert(hcl.Stdout, qt.Contains, "// ptah:not-described policy")
			c.Assert(hcl.Stdout, qt.Contains, `codec = sql("ZSTD(3)")`)
			c.Assert(hcl.Stdout, qt.Not(qt.Contains), "row_policy")
			c.Assert(strings.Count(hcl.Stdout, "// ptah:not-described workload_entity"), qt.Equals, workloadRecords[server.name])
			c.Assert(sql.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", sql.Stdout, sql.Stderr))
			c.Assert(sql.Stdout, qt.Contains, "-- ptah:not-described policy")
			c.Assert(sql.Stdout, qt.Contains, "CODEC(ZSTD(3))")
			c.Assert(sql.Stdout, qt.Not(qt.Contains), "ROW POLICY")
			c.Assert(strings.Count(sql.Stdout, "-- ptah:not-described workload_entity"), qt.Equals, workloadRecords[server.name])

			c.Assert(os.WriteFile(filepath.Join(dir, "schema.hcl"), []byte(hcl.Stdout), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(dir, "schema.sql"), []byte(sql.Stdout), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(dir, "claims.sql"), []byte(withoutPolicyLimit(sql.Stdout)), 0o600), qt.IsNil)
			for _, file := range []string{"schema.hcl", "schema.sql"} {
				got := outlivedRun(c, dir, "schema", "drift", "--schema-file", file, "--db-url", adminURL)
				c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("%s\nstdout:\n%s\nstderr:\n%s", file, got.Stdout, got.Stderr))
			}
			control := outlivedRun(c, dir, "schema", "drift", "--schema-file", "claims.sql", "--db-url", adminURL)
			c.Assert(control.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", control.Stdout, control.Stderr))
			c.Assert(control.Stdout, qt.Contains, "- feature_changes:ptah.run/clickhouse/row-policy-change: 1 (destructive)")
		})
	}
}
