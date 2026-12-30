//go:build integration

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// oraclePhysicalSteps are the schema files TestOraclePhysicalAttributesE2E
// applies in turn: one that creates a table and an index with PCTFREE and
// INITRANS, one that changes both values of the table, one that changes both
// values of the index and nothing else of its table, one that changes the keys
// of the index beside its values, which replaces it, and one that leaves the
// values out, which declares the server's defaults. Each step names the values the catalog
// holds after it, and the statement its plan writes.
var oraclePhysicalSteps = []struct {
	name   string
	schema string
	plan   string
	table  [2]int
	index  [2]int
}{
	{
		name: "create",
		schema: "CREATE TABLE pa_t (id NUMBER PRIMARY KEY, name VARCHAR2(40)) PCTFREE 20 INITRANS 4;\n" +
			"CREATE INDEX pa_t_name ON pa_t (name) PCTFREE 15 INITRANS 3;\n",
		plan:  "CREATE INDEX pa_t_name ON pa_t (name) PCTFREE 15 INITRANS 3;",
		table: [2]int{20, 4}, index: [2]int{15, 3},
	},
	{
		name: "the table's values",
		schema: "CREATE TABLE pa_t (id NUMBER PRIMARY KEY, name VARCHAR2(40)) PCTFREE 25 INITRANS 6;\n" +
			"CREATE INDEX pa_t_name ON pa_t (name) PCTFREE 15 INITRANS 3;\n",
		plan:  "ALTER TABLE pa_t MOVE ONLINE PCTFREE 25 INITRANS 6;",
		table: [2]int{25, 6}, index: [2]int{15, 3},
	},
	{
		name: "the index's values alone",
		schema: "CREATE TABLE pa_t (id NUMBER PRIMARY KEY, name VARCHAR2(40)) PCTFREE 25 INITRANS 6;\n" +
			"CREATE INDEX pa_t_name ON pa_t (name) PCTFREE 12 INITRANS 5;\n",
		plan:  "ALTER INDEX pa_t_name REBUILD ONLINE PCTFREE 12 INITRANS 5;",
		table: [2]int{25, 6}, index: [2]int{12, 5},
	},
	{
		name: "the index's keys and its values",
		schema: "CREATE TABLE pa_t (id NUMBER PRIMARY KEY, name VARCHAR2(40)) PCTFREE 25 INITRANS 6;\n" +
			"CREATE INDEX pa_t_name ON pa_t (name, id) PCTFREE 14 INITRANS 4;\n",
		plan:  "Planned schema changes:\nDROP INDEX PA_T_NAME;\nCREATE INDEX pa_t_name ON pa_t (name, id) PCTFREE 14 INITRANS 4;\n",
		table: [2]int{25, 6}, index: [2]int{14, 4},
	},
	{
		name:   "the defaults",
		schema: "CREATE TABLE pa_t (id NUMBER PRIMARY KEY, name VARCHAR2(40));\nCREATE INDEX pa_t_name ON pa_t (name, id);\n",
		plan:   "ALTER TABLE pa_t MOVE ONLINE PCTFREE 10 INITRANS 1;",
		table:  [2]int{10, 1}, index: [2]int{10, 2},
	},
}

// TestOraclePhysicalAttributesE2E applies each step with `ptah schema apply`
// and reads USER_TABLES and USER_INDEXES back. The values are the server's to
// state: a plan that writes a clause Oracle ignores, or a rewrite it refuses,
// shows here and in no offline test. After each step a dry run finds nothing
// to change, so the read and the declaration agree, defaults included.
func TestOraclePhysicalAttributesE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.Oracle)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	conn, err := dbschema.ConnectToDatabase(ctx, dbURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	c.Assert(conn.SchemaWriter().DropAllTables(ctx), qt.IsNil)
	defer func() {
		c.Check(conn.SchemaWriter().DropAllTables(context.WithoutCancel(ctx)), qt.IsNil)
	}()

	root := c.TempDir()
	options := clirun.Options{Dir: root, Env: clirun.WithoutPtahVariables(os.Environ()), Timeout: 2 * time.Minute}
	for _, step := range oraclePhysicalSteps {
		c.Assert(os.WriteFile(filepath.Join(root, "schema.sql"), []byte("-- ptah:target oracle\n"+step.schema), 0o600), qt.IsNil)
		applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", dbURL, "--schema-file", "schema.sql", "--auto-approve")
		c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s\nstdout:\n%s\nstderr:\n%s", step.name, applied.Stdout, applied.Stderr))
		c.Assert(applied.Stdout, qt.Contains, step.plan, qt.Commentf("%s", step.name))

		c.Assert(oraclePhysicalValues(c, conn, "SELECT pct_free, ini_trans FROM user_tables WHERE table_name = 'PA_T'"), qt.Equals, step.table,
			qt.Commentf("%s: the table", step.name))
		c.Assert(oraclePhysicalValues(c, conn, "SELECT pct_free, ini_trans FROM user_indexes WHERE index_name = 'PA_T_NAME'"), qt.Equals, step.index,
			qt.Commentf("%s: the index", step.name))

		synced := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", dbURL, "--schema-file", "schema.sql", "--dry-run")
		c.Assert(synced.ExitCode, qt.Equals, 0, qt.Commentf("%s\nstderr:\n%s", step.name, synced.Stderr))
		c.Assert(synced.Stdout, qt.Contains, "Schema is synced, no changes to be made.", qt.Commentf("%s\nstdout:\n%s", step.name, synced.Stdout))
	}
}

// oraclePhysicalValues runs query, which selects PCTFREE and INITRANS of one
// object, and returns them.
func oraclePhysicalValues(c *qt.C, conn *dbschema.DatabaseConnection, query string) [2]int {
	c.Helper()
	var values [2]int
	c.Assert(conn.QueryRowContext(c.Context(), query).Scan(&values[0], &values[1]), qt.IsNil)
	return values
}
