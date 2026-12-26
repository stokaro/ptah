//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestClickHouseKeyExpressionE2E_HappyPath applies a primary key of the column
// list that holds an expression, reads the keys the server stores, and compares
// the database with the same file. There is no drift only where the key Ptah
// sent is the key the file states.
func TestClickHouseKeyExpressionE2E_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name        string
		table       string
		wantPrimary string
		wantSorting string
	}{
		{
			name:        "with no ORDER BY",
			table:       "(id UInt64, ts DateTime, PRIMARY KEY (toDate(ts), id)) ENGINE = MergeTree",
			wantPrimary: "toDate(ts), id",
			wantSorting: "toDate(ts), id",
		},
		{
			name:        "beside an ORDER BY",
			table:       "(id UInt64, ts DateTime, PRIMARY KEY (toDate(ts))) ENGINE = MergeTree ORDER BY (toDate(ts), id)",
			wantPrimary: "(toDate(ts))",
			wantSorting: "toDate(ts), id",
		},
		{
			name:        "over quoted names",
			table:       "(`the id` UInt64, `the time` DateTime, PRIMARY KEY (toDate(`the time`), `the id`)) ENGINE = MergeTree",
			wantPrimary: "toDate(`the time`), `the id`",
			wantSorting: "toDate(`the time`), `the id`",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			url := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			schema := writtenSchema(c, "CREATE TABLE t "+test.table+";\n")

			applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", schema, "--auto-approve")
			drift := runPtahIn(c, "schema", "drift", "--db-url", url, "--schema-file", schema)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(drift.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(drift))
			c.Assert(catalogReadBack(c, url, []string{
				"SELECT primary_key FROM system.tables WHERE database = currentDatabase() AND name = 't'",
				"SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't'",
			}), qt.DeepEquals, [][]string{{test.wantPrimary}, {test.wantSorting}})
		})
	}
}
