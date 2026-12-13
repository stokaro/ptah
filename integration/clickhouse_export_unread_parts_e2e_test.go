//go:build integration

package integration_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// inspectedUser creates a user that may read the inspected database and no
// system table that a grant on the database does not cover.
var inspectedUser = []string{
	"CREATE USER {user} IDENTIFIED BY '" + connectingRolePassword + "'",
	"GRANT SELECT ON {db}.* TO {user}",
}

// A SQL, HCL or DBML document states every skipping index of a table, so an
// export by an account the server refuses system.data_skipping_indices
// (code 497 on 24.10 and 26.11) is refused, naming the table to grant SELECT
// on, and writes nothing. Without the refusal the export exits 0 and writes
// the table without its INDEX, and a plan of that export against the database
// read by an account that sees the index drops it.
func TestSchemaInspectRefusesADocumentWithoutTheSkippingIndexesE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
		format string
		want   string
	}{
		{name: "26.11/sql", engine: dbtarget.ClickHouse, format: "sql", want: "a SQL document states every skipping index"},
		{name: "26.11/hcl", engine: dbtarget.ClickHouse, format: "hcl", want: "an HCL schema states every skipping index"},
		{name: "26.11/dbml", engine: dbtarget.ClickHouse, format: "dbml", want: "a DBML document states every skipping index"},
		{name: "24.10/sql", engine: dbtarget.ClickHouse2410, format: "sql", want: "a SQL document states every skipping index"},
		{name: "24.10/hcl", engine: dbtarget.ClickHouse2410, format: "hcl", want: "an HCL schema states every skipping index"},
		{name: "24.10/dbml", engine: dbtarget.ClickHouse2410, format: "dbml", want: "a DBML document states every skipping index"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			database := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			_, err := connectDevDialect(c, database).ExecContext(c.Context(), indexedTable)
			c.Assert(err, qt.IsNil)
			names := grantedDevUser(c, adminURL, databaseNameOf(c, database), inspectedUser)

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"schema", "inspect", "--db-url", connectedAs(c, database, names.Replace("{user}")), "--format", test.format)

			c.Assert(got.ExitCode, qt.Equals, 2, historyComment(got))
			c.Assert(got.Stderr, qt.Contains, test.want)
			c.Assert(got.Stderr, qt.Contains, "ClickHouse skipping indexes were not captured (the account may not read system.data_skipping_indices")
			c.Assert(got.Stderr, qt.Contains, ", so each table would be written without its indexes; grant SELECT on "+
				"system.data_skipping_indices to the connection's user")
			c.Assert(got.Stdout, qt.Equals, "")
		})
	}
}

// An account granted SELECT on system.data_skipping_indices gets each
// document with the index, on both lines.
func TestSchemaInspectWritesTheSkippingIndexOfAnAccountThatReadsItE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
		format string
	}{
		{name: "26.11/sql", engine: dbtarget.ClickHouse, format: "sql"},
		{name: "26.11/hcl", engine: dbtarget.ClickHouse, format: "hcl"},
		{name: "26.11/dbml", engine: dbtarget.ClickHouse, format: "dbml"},
		{name: "24.10/sql", engine: dbtarget.ClickHouse2410, format: "sql"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			database := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			_, err := connectDevDialect(c, database).ExecContext(c.Context(), indexedTable)
			c.Assert(err, qt.IsNil)
			names := grantedDevUser(c, adminURL, databaseNameOf(c, database),
				slices.Concat(inspectedUser, []string{"GRANT SELECT ON system.data_skipping_indices TO {user}"}))

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"schema", "inspect", "--db-url", connectedAs(c, database, names.Replace("{user}")), "--format", test.format)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(got.Stdout, qt.Contains, "s_bf")
		})
	}
}

// A SQL document states every refresh schedule, so an export by an account
// the server refuses system.view_refreshes is refused on 26.11 and writes
// nothing. Without the refusal it exits 0 and writes the refreshable view as
// a plain one; the HCL export is refused the same way by its encoder.
func TestSchemaInspectRefusesASQLDocumentWithoutTheRefreshSchedulesE2E(t *testing.T) {
	c := qt.New(t)
	adminURL := dbtarget.URL(c, dbtarget.ClickHouse)
	database := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	for _, statement := range []string{
		"CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x",
		"CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 HOUR ENGINE = MergeTree ORDER BY x AS SELECT x FROM src",
	} {
		_, err := connectDevDialect(c, database).ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	names := grantedDevUser(c, adminURL, databaseNameOf(c, database),
		slices.Concat(inspectedUser, []string{"GRANT SELECT ON system.data_skipping_indices TO {user}"}))

	got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
		"schema", "inspect", "--db-url", connectedAs(c, database, names.Replace("{user}")), "--format", "sql")

	c.Assert(got.ExitCode, qt.Equals, 2, historyComment(got))
	c.Assert(got.Stderr, qt.Contains, "its refresh schedule was not captured (the account may not read system.view_refreshes")
	c.Assert(got.Stderr, qt.Contains, "and a SQL document states every schedule, so the view would be written as a plain one; "+
		"grant SELECT on system.view_refreshes to the connection's user")
	c.Assert(got.Stdout, qt.Equals, "")
}
