//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// A table with an add_minmax_index_for_* setting gets a skipping index on each
// matching column from the server, which lists it beside the declared ones.
// The schema does not state it and cannot: the server refuses a declaration of
// the name. So the next plan is empty, and an export of the table states the
// setting and the declared index alone. The setting exists from 25.1.
func TestClickHouseServerAddedIndexIsNotPlannedE2E(t *testing.T) {
	c := qt.New(t)
	url, _ := rebuildScratch(c)
	schema := writtenSchema(c, "CREATE TABLE events (id UInt64, n Int32, value String, INDEX by_value value TYPE bloom_filter GRANULARITY 1)\n"+
		"ENGINE = MergeTree ORDER BY id SETTINGS add_minmax_index_for_numeric_columns = 1;\n")
	apply := func(file string) string {
		result := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--auto-approve")
		c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
		return result.Stdout
	}
	apply(schema)
	c.Assert(catalogReadBack(c, url, []string{
		"SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase()",
	}), qt.DeepEquals, [][]string{{"auto_minmax_index_id", "auto_minmax_index_n", "by_value"}})

	again := apply(schema)
	exported := runPtahIn(c, "schema", "inspect", "--db-url", url, "--format", "sql")

	c.Assert(again, qt.Equals, "Schema is synced, no changes to be made.\n")
	c.Assert(exported.ExitCode, qt.Equals, 0, historyComment(exported))
	c.Assert(exported.Stdout, qt.Contains, "by_value")
	c.Assert(exported.Stdout, qt.Not(qt.Contains), "auto_minmax_index")
	c.Assert(apply(writtenSchema(c, exported.Stdout)), qt.Equals, "Schema is synced, no changes to be made.\n")
}
