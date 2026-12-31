//go:build integration

package integration_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestClickHouseKeptRowPolicyIsRatedAsUnchangedE2E drops the table of a policy a
// client created, which leaves the policy behind, and plans the table and the same
// policy again. The server stores a filter without parentheses where the statement
// wrote none, and Ptah asks it for the declared one in parentheses. The plan
// alters the policy, which is no change of what its users read, so the statement
// is not rated destructive. With another filter it is.
func TestClickHouseKeptRowPolicyIsRatedAsUnchangedE2E(t *testing.T) {
	c := qt.New(t)
	tests := []struct{ filter, severity, reason string }{
		{filter: "tenant = 1", severity: "warning", reason: "restating a row policy as it is keeps the rows its users read"},
		{filter: "tenant = 2", severity: "destructive", reason: "access effect is unknown: changing a row policy's filter changes the rows its users see"},
	}
	for _, server := range clickHouseServers(c) {
		for _, test := range tests {
			t.Run(server.name+" "+test.filter, func(t *testing.T) {
				c := qt.New(t)
				url, _ := clickHouseApplyTwice(c, server.url)
				conn := connectDevDialect(c, url)
				var database string
				c.Assert(conn.QueryRowContext(c.Context(), "SELECT currentDatabase()").Scan(&database), qt.IsNil)
				c.Cleanup(func() {
					_, err := conn.ExecContext(context.Background(), "DROP ROW POLICY IF EXISTS tenant_rows ON `"+database+"`.kept")
					c.Check(err, qt.IsNil)
				})
				const create = "CREATE TABLE kept (id Int32, tenant Int32) ENGINE = MergeTree ORDER BY id"
				rebuildExec(c, conn, create, "CREATE ROW POLICY tenant_rows ON kept USING tenant = 1 TO ALL", "DROP TABLE kept SYNC")
				schema := writeSchemaSQL(c, create+";\nCREATE ROW POLICY tenant_rows ON kept USING "+test.filter+" TO ALL;\n")

				planned := rowTTLRatingPlan(c, url, schema)

				c.Assert(planned, qt.HasLen, 2)
				c.Assert(planned[0].SQL, qt.Contains, "ALTER ROW POLICY `tenant_rows` ON `kept` USING ("+test.filter+")")
				c.Assert(planned[0].Severity, qt.Equals, test.severity)
				c.Assert(planned[0].Reason, qt.Contains, test.reason)
			})
		}
	}
}
