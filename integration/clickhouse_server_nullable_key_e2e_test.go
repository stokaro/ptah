//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestClickHouseReadsATableThatTakesAllowNullableKeyFromTheServerE2E reads a
// table whose key holds a Nullable column and whose SETTINGS name no
// allow_nullable_key, which leaves the table to the server's merge_tree
// default. ClickHouse makes such a table when `RESET SETTING
// allow_nullable_key` follows a CREATE TABLE that set it, whatever the
// default. The read asks the server for the default and states the setting
// only where the default turns it on, so the inspected document holds the
// table's settings as it runs with them, and compares unchanged.
func TestClickHouseReadsATableThatTakesAllowNullableKeyFromTheServerE2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	conn := connectDevDialect(c, database)
	for _, statement := range []string{
		"CREATE TABLE t (id Int32, d Nullable(Date)) ENGINE = MergeTree ORDER BY (id, d) SETTINGS allow_nullable_key = 1",
		"ALTER TABLE t RESET SETTING allow_nullable_key",
	} {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	serverDefault := catalogReadBack(c, database, []string{"SELECT value FROM system.merge_tree_settings WHERE name = 'allow_nullable_key'"})[0][0]
	want := map[string]string{
		"0": `value = "index_granularity = 8192"`,
		"1": `value = "index_granularity = 8192, allow_nullable_key = 1"`,
	}[serverDefault]

	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database)
	file := filepath.Join(c.TempDir(), "schema.hcl")
	c.Assert(os.WriteFile(file, []byte(inspected.Stdout), 0o600), qt.IsNil)
	compared := runPtahIn(c, "schema", "compare", "--schema-file", file, "--db-url", database)

	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(want, qt.Not(qt.Equals), "")
	c.Assert(inspected.Stdout, qt.Contains, want, historyComment(inspected))
	c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))
	c.Assert(compared.Stdout, qt.Contains, "No schema differences detected.", historyComment(compared))
}
