//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestClickHouseAddsANullableColumnTheNewKeyReadsE2E adds a nullable column
// that the new sorting key reads inside ifNull, in the ALTER TABLE that
// changes the key, and plans nothing on the next apply. The server accepts the
// change; refusing it as a Nullable sorting-key column refuses a change
// ClickHouse makes (stokaro/ptah#7003).
func TestClickHouseAddsANullableColumnTheNewKeyReadsE2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	write := func(name, schema string) []string {
		file := filepath.Join(c.TempDir(), name)
		c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
		return []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}
	}
	first := write("first.sql", "CREATE TABLE t (id Int32) ENGINE = MergeTree ORDER BY id;\n")
	second := write("second.sql", "CREATE TABLE t (id Int32, c Nullable(Int32)) ENGINE = MergeTree ORDER BY (id, ifNull(c, 0));\n")

	created := runPtahIn(c, first...)
	changed := runPtahIn(c, second...)
	again := runPtahIn(c, second...)

	c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
	c.Assert(changed.ExitCode, qt.Equals, 0, historyComment(changed))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
	reads := []string{
		"SELECT concat(name, ' ', type) FROM system.columns WHERE database = currentDatabase() AND table = 't'",
		"SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't'",
	}
	c.Assert(catalogReadBack(c, database, reads), qt.DeepEquals, [][]string{{"c Nullable(Int32)", "id Int32"}, {"id, ifNull(c, 0)"}})
}
