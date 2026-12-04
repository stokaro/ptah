//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// clickHouseKeyColumnsTable is a table whose sorting key reads id and d and
// whose partition key reads p, with each column's default and comment as
// columns gives them.
func clickHouseKeyColumnsTable(columns string) string {
	return "CREATE TABLE t (" + columns + ") ENGINE = MergeTree PARTITION BY p ORDER BY (id, ifNull(d, toDate('1970-01-01')));\n"
}

// TestClickHouseChangesKeyColumnMetadataInPlaceE2E changes the comment and
// the default of columns the sorting key and the partition key read, and plans
// nothing on the next apply. The server makes both changes in place; refusing
// them as a storage rewrite refuses a change ClickHouse makes
// (stokaro/ptah#7004).
func TestClickHouseChangesKeyColumnMetadataInPlaceE2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	write := func(name, schema string) []string {
		file := filepath.Join(c.TempDir(), name)
		c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
		return []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}
	}
	first := write("first.sql", clickHouseKeyColumnsTable("id Int32, d Nullable(Date), p Int32 DEFAULT 1"))
	second := write("second.sql", clickHouseKeyColumnsTable(
		"id Int32 COMMENT 'key', d Nullable(Date) DEFAULT toDate('2000-01-01') COMMENT 'day', p Int32 COMMENT 'part'",
	))

	created := runPtahIn(c, first...)
	changed := runPtahIn(c, second...)
	again := runPtahIn(c, second...)

	c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
	c.Assert(changed.ExitCode, qt.Equals, 0, historyComment(changed))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
	reads := []string{
		"SELECT concat(name, ' ', type, ' [', default_kind, ' ', default_expression, '] ', comment) FROM system.columns " +
			"WHERE database = currentDatabase() AND table = 't'",
	}
	c.Assert(catalogReadBack(c, database, reads), qt.DeepEquals, [][]string{{
		"d Nullable(Date) [DEFAULT toDate('2000-01-01')] day",
		"id Int32 [ ] key",
		"p Int32 [ ] part",
	}})
}

// TestClickHouseRefusesAKeyColumnTypeChangeE2E keeps refusing a type change
// of a sorting-key column before anything runs, as the server refuses it:
// `ALTER of key column id is forbidden`.
func TestClickHouseRefusesAKeyColumnTypeChangeE2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	write := func(name, schema string) []string {
		file := filepath.Join(c.TempDir(), name)
		c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
		return []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}
	}
	first := write("first.sql", clickHouseKeyColumnsTable("id Int32, d Nullable(Date), p Int32"))
	second := write("second.sql", clickHouseKeyColumnsTable("id Int64, d Nullable(Date), p Int32"))

	created := runPtahIn(c, first...)
	refused := runPtahIn(c, second...)

	c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
	c.Assert(refused.Stderr, qt.Contains, `column "id" is used by ClickHouse storage; its removal or modification requires a storage rewrite`)
	reads := []string{"SELECT concat(name, ' ', type) FROM system.columns WHERE database = currentDatabase() AND table = 't'"}
	c.Assert(catalogReadBack(c, database, reads), qt.DeepEquals, [][]string{{"d Nullable(Date)", "id Int32", "p Int32"}})
}
