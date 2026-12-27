//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// The server resolves the columns that a value, a TTL and a skipping index read
// when a statement runs. It refuses a TTL over a column that does not exist yet
// (code 47), a drop of a column an index still reads (code 47), and a drop of a
// column another one still reads (code 44). A ClickHouse plan has no
// transaction, so a refused statement leaves the ones before it applied. Each
// case applies one schema over the other and back, and each apply leaves
// nothing to plan.
func TestClickHouseDependentColumnChangesApplyE2E(t *testing.T) {
	const engine = " ENGINE = MergeTree ORDER BY id;\n"
	const keyed = " ENGINE = MergeTree PRIMARY KEY id ORDER BY (id, c);\n"
	tests := []struct {
		name, from, to string
		// stored reads what the second schema leaves in the table.
		stored string
		want   []string
	}{
		{
			name:   "a TTL over an added date column",
			from:   "CREATE TABLE t (id Int32, note String TTL a + INTERVAL 1 DAY, a DateTime)" + engine,
			to:     "CREATE TABLE t (id Int32, note String TTL b + INTERVAL 1 DAY, b DateTime, late String TTL d + INTERVAL 1 DAY, d DateTime)" + engine,
			stored: "SELECT arrayJoin(extractAll(create_table_query, 'TTL [a-z]+')) FROM system.tables WHERE database = currentDatabase() AND name = 't'",
			want:   []string{"TTL b", "TTL d"},
		},
		{
			name:   "a TTL over a column whose type changes",
			from:   "CREATE TABLE t (id Int32, note String, ts UInt32)" + engine,
			to:     "CREATE TABLE t (id Int32, note LowCardinality(String) TTL ts + INTERVAL 1 DAY, ts DateTime, more String TTL ts + INTERVAL 1 WEEK)" + engine,
			stored: "SELECT name || ' ' || type FROM system.columns WHERE database = currentDatabase() AND table = 't'",
			want:   []string{"id Int32", "more String", "note LowCardinality(String)", "ts DateTime"},
		},
		{
			name:   "a column and the index over it",
			from:   "CREATE TABLE t (id Int32, x String, y String, INDEX moved x TYPE bloom_filter, INDEX gone lower(x) TYPE bloom_filter)" + engine,
			to:     "CREATE TABLE t (id Int32, y String, INDEX moved y TYPE bloom_filter)" + engine,
			stored: "SELECT name || ' ' || expr FROM system.data_skipping_indices WHERE database = currentDatabase()",
			want:   []string{"moved y"},
		},
		{
			name: "a new sorting key beside a codec, a TTL and EPHEMERAL columns",
			from: "CREATE TABLE t (id Int32, ts DateTime)" + engine,
			to: "CREATE TABLE t (id Int32, ts DateTime, c Int32 CODEC(Delta, ZSTD(3)), note String CODEC(ZSTD(9)) TTL at + INTERVAL 1 DAY, at DateTime, " +
				"h String DEFAULT upper(raw), raw String EPHEMERAL)" + keyed,
			stored: "SELECT name || ' ' || default_kind || ' ' || compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't'",
			want:   []string{"at  ", "c  CODEC(Delta(4), ZSTD(3))", "h DEFAULT ", "id  ", "note  CODEC(ZSTD(9))", "raw EPHEMERAL ", "ts  "},
		},
	}
	for _, line := range storedViewLines {
		for _, test := range tests {
			t.Run(line.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				url := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
				apply := func(schema string) string {
					result := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", writtenSchema(c, schema), "--auto-approve", "--allow-value-rounding")
					c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
					return result.Stdout
				}
				apply(test.from)
				_, err := connectDevDialect(c, url).ExecContext(c.Context(), "INSERT INTO t (id) VALUES (1)")
				c.Assert(err, qt.IsNil)

				apply(test.to)
				again := apply(test.to)
				stored := catalogReadBack(c, url, []string{test.stored, "SELECT toString(count()) FROM t"})
				apply(test.from)
				back := apply(test.from)

				c.Assert(again, qt.Equals, "Schema is synced, no changes to be made.\n")
				c.Assert(stored, qt.DeepEquals, [][]string{test.want, {"1"}})
				c.Assert(back, qt.Equals, "Schema is synced, no changes to be made.\n")
			})
		}
	}
}
