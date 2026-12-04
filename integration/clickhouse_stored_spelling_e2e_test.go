//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/dbtarget"
)

// clickHouseStoredSpellingSchema declares keys, a skipping index and defaults
// in forms ClickHouse 24.10, 26.3 and 26.11 store in another spelling. They
// store CAST(e AS Int64) and e::Int64 as CAST(e, 'Int64'), d::Date as
// CAST(d, 'Date'), CASE WHEN f > 0 THEN 1 ELSE 0 END as multiIf(f > 0, 1, 0),
// and f IS NOT DISTINCT FROM 1 as f <=> 1, in system.tables, in
// system.data_skipping_indices and in system.columns.default_expression. The
// test has no 24.10 row: that line creates the table but refuses the insert
// with "Function isNotDistinctFrom can be used only in the JOIN ON section"
// when it computes the key and the default of a row.
const clickHouseStoredSpellingSchema = "CREATE TABLE spellings (\n" +
	"  id Int32,\n" +
	"  d DateTime,\n" +
	"  e Int32,\n" +
	"  f Int32,\n" +
	"  g Int64 DEFAULT CAST(e AS Int64),\n" +
	"  h UInt8 DEFAULT e IS NOT DISTINCT FROM f,\n" +
	"  k UInt8 DEFAULT (CASE WHEN e > 0 THEN 1 ELSE 0 END),\n" +
	"  m Int64 DEFAULT (e::Int64),\n" +
	"  INDEX i CAST(e AS Int64) TYPE minmax GRANULARITY 1\n" +
	") ENGINE = MergeTree\n" +
	"PARTITION BY toYYYYMM(d::Date)\n" +
	"PRIMARY KEY (id, d::Date)\n" +
	"ORDER BY (id, d::Date, CAST(e AS Int64), CASE WHEN f > 0 THEN 1 ELSE 0 END, f IS NOT DISTINCT FROM 1);\n"

// TestApplyConvergesOnAClickHouseStoredSpellingE2E applies
// clickHouseStoredSpellingSchema twice through `ptah schema apply`. The second
// apply plans nothing, which says each comparison reads the spelling the
// server stores as the one the file declares, and a row that takes every
// default reads back what the server computed. Compared by tokens, the
// second apply plans the storage keys again and refuses them as a rewrite of
// the table.
func TestApplyConvergesOnAClickHouseStoredSpellingE2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(clickHouseStoredSpellingSchema), 0o600), qt.IsNil)
	apply := []string{"schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve"}

	applied := runPtahIn(c, apply...)
	again := runPtahIn(c, apply...)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
	applyEngineFile(c, database, platform.ClickHouse, "INSERT INTO spellings (id, d, e, f) VALUES (1, '2001-02-03 04:05:06', 5, 5);\n")
	reads := []string{
		"SELECT concat(toString(g), ',', toString(h), ',', toString(k), ',', toString(m)) FROM spellings",
		"SELECT concat(sorting_key, ' | ', primary_key, ' | ', partition_key) FROM system.tables WHERE database = currentDatabase() AND name = 'spellings'",
	}
	c.Assert(catalogReadBack(c, database, reads), qt.DeepEquals, [][]string{
		{"5,1,1,5"},
		{"id, CAST(d, 'Date'), CAST(e, 'Int64'), multiIf(f > 0, 1, 0), f <=> 1 | id, CAST(d, 'Date') | toYYYYMM(CAST(d, 'Date'))"},
	})
}
