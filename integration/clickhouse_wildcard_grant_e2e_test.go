//go:build integration

package integration_test

import (
	"context"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// A grant on a prefix, `GRANT SELECT ON db.logs_* TO r`, is stored with the
// prefix in the table column of system.grants, on both lines. Read as a grant
// on a table named logs_, it is revoked by that name, which leaves the wildcard
// grant and adds a partial revoke beside it. 26.12 marks the row, so a schema
// that manages the role is refused. 24.10 does not, so the plan leaves the
// grant alone and the read names it.
func TestClickHouseWildcardGrantIsNotRevokedE2E(t *testing.T) {
	tests := []struct {
		name       string
		engine     dbtarget.Engine
		wantExit   int
		wantStdout string
		wantStderr string
		wantReport string
	}{
		{
			name: "26.12", engine: dbtarget.ClickHouse, wantExit: 2,
			wantStderr: "holds SELECT on {db}.logs_*: Ptah manages ClickHouse grants on one database or one table, not wildcard scopes",
			wantReport: "table {db}.logs_* is granted to a role",
		},
		{
			name: "24.10", engine: dbtarget.ClickHouse2410,
			wantStdout: "Schema is synced, no changes to be made.\n",
			wantStderr: "[SELECT on {db}.logs_ to ptah_{db}]",
			wantReport: "table {db}.logs_ is granted to a role",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			url := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			database := databaseNameOf(c, url)
			role := "ptah_" + database
			conn := connectDevDialect(c, url)
			admin := connectDevDialect(c, adminURL)
			c.Cleanup(func() {
				_, err := admin.ExecContext(context.WithoutCancel(c.Context()), "DROP ROLE IF EXISTS "+role)
				c.Check(err, qt.IsNil)
			})
			schema := writtenSchema(c, "CREATE TABLE events (id UInt64) ENGINE = MergeTree ORDER BY id;\n"+
				"CREATE ROLE "+role+";\nGRANT SELECT ON "+database+".events TO "+role+";\n")
			applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", schema, "--auto-approve")
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			_, err := conn.ExecContext(c.Context(), "GRANT SELECT ON "+database+".logs_* TO "+role)
			c.Assert(err, qt.IsNil)

			again := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", schema, "--auto-approve")

			c.Assert(again.ExitCode, qt.Equals, test.wantExit, historyComment(again))
			c.Assert(again.Stdout, qt.Equals, test.wantStdout)
			c.Assert(again.Stderr, qt.Contains, strings.ReplaceAll(test.wantStderr, "{db}", database))
			c.Assert(catalogReadBack(c, url, []string{
				"SELECT table || ' ' || toString(is_partial_revoke) FROM system.grants WHERE role_name = '" + role + "' ORDER BY table",
			}), qt.DeepEquals, [][]string{{"events 0", "logs_ 0"}})

			// The report names the grant: by its pattern where the server marks it,
			// and by the name it stores where it does not.
			security := runPtahIn(c, "schema", "security", "--db-url", url)
			c.Assert(security.ExitCode, qt.Equals, 0, historyComment(security))
			c.Assert(security.Stdout, qt.Contains, strings.ReplaceAll(test.wantReport, "{db}", database))
			c.Assert(security.Stdout, qt.Contains, "role "+role)
		})
	}
}
