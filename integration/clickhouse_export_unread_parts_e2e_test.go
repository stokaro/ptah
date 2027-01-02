//go:build integration

package integration_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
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

// introspectUser may read the introspected database and its row policies,
// and no other system table a grant on the database does not cover.
var introspectUser = []string{
	"CREATE USER {user} IDENTIFIED BY '" + connectingRolePassword + "'",
	"GRANT SELECT, SHOW ON {db}.* TO {user}",
	"GRANT SELECT ON system.row_policies TO {user}",
}

// The Go files introspect writes declare every skipping index of a table, so
// introspect by an account the server refuses system.data_skipping_indices is
// refused on both lines, naming the table to grant SELECT on, and writes no
// file. The encoders see only the kinds they declare, which leave the indexes
// out, so without the check on the whole read introspect exits 0 and writes
// the table without its INDEX.
func TestIntrospectRefusesGoFilesWithoutTheSkippingIndexesE2E(t *testing.T) {
	for _, server := range []struct {
		name   string
		engine dbtarget.Engine
	}{{name: "26.11", engine: dbtarget.ClickHouse}, {name: "24.10", engine: dbtarget.ClickHouse2410}} {
		engine := server.engine
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, engine)
			database := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			_, err := connectDevDialect(c, database).ExecContext(c.Context(), indexedTable)
			c.Assert(err, qt.IsNil)
			names := grantedDevUser(c, adminURL, databaseNameOf(c, database), introspectUser)
			out := filepath.Join(c.TempDir(), "models")

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"introspect", "--db-url", connectedAs(c, database, names.Replace("{user}")), "--output", out, "--single-file")

			c.Assert(got.ExitCode, qt.Equals, 2, historyComment(got))
			c.Assert(got.Stderr, qt.Contains, "ClickHouse skipping indexes were not captured (the account may not read system.data_skipping_indices")
			c.Assert(got.Stderr, qt.Contains, "a Go annotation states every skipping index")
			_, err = os.Stat(out)
			c.Assert(err, qt.ErrorIs, fs.ErrNotExist)
		})
	}
}

// An account the server refuses both system.data_skipping_indices and
// system.view_refreshes gets one refusal from introspect that names both
// parts, so its owner grants both tables after one run, and no Go file. The
// database holds a skipping index and a refreshable view.
func TestIntrospectNamesEveryPartItCouldNotEstablishE2E(t *testing.T) {
	for _, server := range []struct {
		name   string
		engine dbtarget.Engine
	}{{name: "26.11", engine: dbtarget.ClickHouse}, {name: "24.10", engine: dbtarget.ClickHouse2410}} {
		engine := server.engine
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, engine)
			database := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			for _, statement := range []string{
				indexedTable,
				"CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 HOUR ENGINE = MergeTree ORDER BY x AS SELECT x FROM t",
			} {
				_, err := connectDevDialect(c, database).ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}
			names := grantedDevUser(c, adminURL, databaseNameOf(c, database), introspectUser)
			out := filepath.Join(c.TempDir(), "models")

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"introspect", "--db-url", connectedAs(c, database, names.Replace("{user}")), "--output", out, "--single-file")

			c.Assert(got.ExitCode, qt.Equals, 2, historyComment(got))
			c.Assert(got.Stderr, qt.Contains, "its refresh schedule was not captured (the account may not read system.view_refreshes")
			c.Assert(got.Stderr, qt.Contains, "; and ClickHouse skipping indexes were not captured (the account may not read "+
				"system.data_skipping_indices")
			_, err := os.Stat(out)
			c.Assert(err, qt.ErrorIs, fs.ErrNotExist)
		})
	}
}

// The control: the same account granted SELECT on
// system.data_skipping_indices gets the Go file with the index.
func TestIntrospectWritesTheSkippingIndexOfAnAccountThatReadsItE2E(t *testing.T) {
	for _, server := range []struct {
		name   string
		engine dbtarget.Engine
	}{{name: "26.11", engine: dbtarget.ClickHouse}, {name: "24.10", engine: dbtarget.ClickHouse2410}} {
		engine := server.engine
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, engine)
			database := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			_, err := connectDevDialect(c, database).ExecContext(c.Context(), indexedTable)
			c.Assert(err, qt.IsNil)
			names := grantedDevUser(c, adminURL, databaseNameOf(c, database),
				slices.Concat(introspectUser, []string{"GRANT SELECT ON system.data_skipping_indices TO {user}"}))
			out := filepath.Join(c.TempDir(), "models")

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
				"introspect", "--db-url", connectedAs(c, database, names.Replace("{user}")), "--output", out, "--single-file")

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			generated := filesIn(c, out)
			c.Assert(generated, qt.Contains, `name="s_bf" fields="s"`)
			c.Assert(generated, qt.Contains, `platform.clickhouse.type="bloom_filter(0.01)"`)
			c.Assert(generated, qt.Contains, `platform.clickhouse.granularity="2"`)
		})
	}
}

// filesIn is the content of every file in dir, in name order.
func filesIn(c *qt.C, dir string) string {
	c.Helper()
	entries, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)
	var content strings.Builder
	for _, entry := range entries {
		body, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		c.Assert(err, qt.IsNil)
		content.Write(body)
	}
	return content.String()
}

// A document that states both parts names every part the read could not
// establish in one refusal, so the account's owner grants both tables after
// one run rather than one per run.
func TestSchemaInspectNamesEveryPartItCouldNotEstablishE2E(t *testing.T) {
	c := qt.New(t)
	adminURL := dbtarget.URL(c, dbtarget.ClickHouse)
	database := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	for _, statement := range []string{
		indexedTable,
		"CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 HOUR ENGINE = MergeTree ORDER BY x AS SELECT x FROM t",
	} {
		_, err := connectDevDialect(c, database).ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	names := grantedDevUser(c, adminURL, databaseNameOf(c, database), inspectedUser)

	got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
		"schema", "inspect", "--db-url", connectedAs(c, database, names.Replace("{user}")), "--format", "sql")

	c.Assert(got.ExitCode, qt.Equals, 2, historyComment(got))
	c.Assert(got.Stderr, qt.Contains, "its refresh schedule was not captured (the account may not read system.view_refreshes")
	c.Assert(got.Stderr, qt.Contains, "; and ClickHouse skipping indexes were not captured (the account may not read "+
		"system.data_skipping_indices")
	c.Assert(got.Stdout, qt.Equals, "")
}
