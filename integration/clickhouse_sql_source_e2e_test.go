//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// A SQL schema file states a table once in a CREATE TABLE, or in a CREATE TABLE
// and the ALTER TABLE statements after it. The server builds the same table
// from both, so each file applied over the other plans nothing.
func TestClickHouseAlterFormsOfASchemaFileE2E(t *testing.T) {
	const engine = " ENGINE = MergeTree ORDER BY id;\n"
	tests := []struct {
		name, whole, altered string
		// stored reads what the server built.
		stored string
		want   []string
	}{
		{
			name: "skipping indexes with IF NOT EXISTS and a position, over a column named type",
			whole: "CREATE TABLE t (id UInt64, type String, v Int32, INDEX by_type type TYPE set(100) GRANULARITY 4, " +
				"INDEX by_v v TYPE minmax, INDEX late (type, v) TYPE bloom_filter)" + engine,
			altered: "CREATE TABLE t (id UInt64, type String, v Int32, INDEX by_v v TYPE minmax)" + engine +
				"ALTER TABLE t ADD INDEX IF NOT EXISTS by_type type TYPE set(100) GRANULARITY 4 FIRST;\n" +
				"ALTER TABLE t ADD INDEX IF NOT EXISTS by_v v TYPE set(1);\n" +
				"ALTER TABLE t ADD INDEX late (type, v) TYPE bloom_filter AFTER by_type;\n",
			stored: "SELECT concat(name, ' ', expr, ' ', type_full, ' ', toString(granularity)) FROM system.data_skipping_indices WHERE database = currentDatabase()",
			want:   []string{"by_type type set(100) 4", "by_v v minmax 1", "late type, v bloom_filter 1"},
		},
		{
			name:    "a type change",
			whole:   "CREATE TABLE t (id UInt64, big UInt64, day Date32)" + engine,
			altered: "CREATE TABLE t (id UInt64, big UInt32, day String)" + engine + "ALTER TABLE t ALTER COLUMN big TYPE UInt64;\nALTER TABLE t ALTER COLUMN day TYPE Date32;\n",
			stored:  "SELECT concat(name, ' ', type) FROM system.columns WHERE database = currentDatabase() AND table = 't'",
			want:    []string{"big UInt64", "day Date32", "id UInt64"},
		},
	}
	for _, line := range storedViewLines {
		for _, test := range tests {
			t.Run(line.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				url := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
				apply := func(schema string) string {
					result := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", writtenSchema(c, schema), "--auto-approve")
					c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
					return result.Stdout
				}

				apply(test.altered)

				c.Assert(catalogReadBack(c, url, []string{test.stored}), qt.DeepEquals, [][]string{test.want})
				c.Assert(apply(test.altered), qt.Equals, "Schema is synced, no changes to be made.\n")
				c.Assert(apply(test.whole), qt.Equals, "Schema is synced, no changes to be made.\n")
			})
		}
	}
}

// JSON and Time name types of ClickHouse's own, whichever statement of a schema
// file states them. The current line is the one that takes a JSON column with no
// setting.
func TestClickHouseTypeChangeToJSONOfASchemaFileE2E(t *testing.T) {
	c := qt.New(t)
	url, _ := rebuildScratch(c)
	schema := writtenSchema(c, "CREATE TABLE t (id UInt64, j Int32) ENGINE = MergeTree ORDER BY id;\nALTER TABLE t ALTER COLUMN j TYPE JSON;\n")
	apply := func() string {
		result := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", schema, "--auto-approve")
		c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
		return result.Stdout
	}

	apply()

	c.Assert(catalogReadBack(c, url, []string{"SELECT concat(name, ' ', type) FROM system.columns WHERE database = currentDatabase() AND table = 't'"}),
		qt.DeepEquals, [][]string{{"id UInt64", "j JSON"}})
	c.Assert(apply(), qt.Equals, "Schema is synced, no changes to be made.\n")
}
