//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// nameCaseDirs are schema directories that declare names differing only in
// case, which the server keeps apart. server creates the scratch database the
// directory is applied to, read is what its catalog holds, and want is that
// read after the apply.
//
// Measured with the statements in one session: ClickHouse 26.11.9 creates a
// view W and a view w, and a table T and a table t; PostgreSQL 18.7 creates a
// table "T" and a table t.
var nameCaseDirs = []struct {
	name   string
	server func(c *qt.C) string
	files  map[string]string
	read   string
	want   []string
}{
	{
		name:   "ClickHouse",
		server: clickHouseScratchURL,
		files: map[string]string{
			"1_a.sql": "CREATE VIEW W AS SELECT 3 AS z;\nCREATE VIEW w AS SELECT 4 AS q;\n",
			"2_b.sql": "CREATE TABLE T (a Int32) ENGINE = MergeTree ORDER BY a;\n",
			"3_c.sql": "CREATE TABLE t (a Int32) ENGINE = MergeTree ORDER BY a;\n",
		},
		read: "SELECT concat(name, ' ', engine) FROM system.tables WHERE database = currentDatabase() AND name NOT LIKE 'ptah%'",
		want: []string{"T MergeTree", "W View", "t MergeTree", "w View"},
	},
	{
		name:   "PostgreSQL",
		server: func(c *qt.C) string { return postgresScratchDevURL(c, "ptah_dir_case") },
		files: map[string]string{
			"1_a.sql": "CREATE TABLE \"T\" (a integer);\n",
			"2_b.sql": "CREATE TABLE t (a integer);\n",
		},
		read: "SELECT relname || ' ' || relkind::text FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind IN ('r', 'v') AND relname NOT LIKE 'ptah%'",
		want: []string{"T r", "t r"},
	},
}

// TestApplyKeepsSchemaDirNamesThatDifferInCaseApartE2E applies each directory
// twice and reads the catalog back. Keyed in lower case, the directory's ledger
// refuses the second name of each pair before any statement runs, and the
// database holds nothing.
func TestApplyKeepsSchemaDirNamesThatDifferInCaseApartE2E(t *testing.T) {
	for _, test := range nameCaseDirs {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := test.server(c)
			dir := c.TempDir()
			for name, text := range test.files {
				c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600), qt.IsNil)
			}

			applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", dir, "--auto-approve")
			again := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", dir, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
			c.Assert(catalogReadBack(c, database, []string{test.read}), qt.DeepEquals, [][]string{test.want})
		})
	}
}
