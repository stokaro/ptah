//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// clickHouseColumnStorageSchema declares a codec on the sorting key column,
// a codec beside a default and a comment, a column TTL, and both on one
// column, in the spellings the server fills in or rewrites.
const clickHouseColumnStorageSchema = "CREATE TABLE t (\n" +
	"  id UInt64 CODEC(Delta, ZSTD),\n" +
	"  d DateTime,\n" +
	"  n Int32 DEFAULT 1 COMMENT 'n' CODEC(ZSTD(1)),\n" +
	"  m Int64 TTL d + INTERVAL 1 DAY,\n" +
	"  f Float32 CODEC(Gorilla) TTL d + INTERVAL 2 DAY,\n" +
	"  u String CODEC(ZSTD(1)),\n" +
	"  s String\n" +
	") ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY id;\n"

// clickHouseColumnStorageSchemaChanged changes the key column's codec and m's
// TTL, removes n's codec and both of f's clauses, gives s both, changes u's
// type with a codec a String cannot take, and adds w with both.
const clickHouseColumnStorageSchemaChanged = "CREATE TABLE t (\n" +
	"  id UInt64 CODEC(LZ4),\n" +
	"  d DateTime,\n" +
	"  n Int32 DEFAULT 1 COMMENT 'n',\n" +
	"  m Int64 TTL d + INTERVAL 3 DAY,\n" +
	"  f Float32,\n" +
	"  u UInt64 CODEC(T64, ZSTD(1)),\n" +
	"  w Int32 CODEC(LZ4) TTL d + INTERVAL 5 DAY,\n" +
	"  s String CODEC(ZSTD(2)) TTL d + INTERVAL 4 DAY\n" +
	") ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY id;\n"

// clickHouseColumnStorageKeyTTL gives the partition key column a TTL, which
// the server refuses with code 44.
const clickHouseColumnStorageKeyTTL = "CREATE TABLE t (\n" +
	"  id UInt64 CODEC(LZ4),\n" +
	"  d DateTime TTL d + INTERVAL 1 DAY,\n" +
	"  n Int32 DEFAULT 1 COMMENT 'n',\n" +
	"  m Int64 TTL d + INTERVAL 3 DAY,\n" +
	"  f Float32,\n" +
	"  u UInt64 CODEC(T64, ZSTD(1)),\n" +
	"  w Int32 CODEC(LZ4) TTL d + INTERVAL 5 DAY,\n" +
	"  s String CODEC(ZSTD(2)) TTL d + INTERVAL 4 DAY\n" +
	") ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY id;\n"

// columnStorageRead lists each column's codec and default as system.columns
// reports them, and the columns' TTLs, which only the table's CREATE
// statement carries, as each column's text up to the next column.
const columnStorageRead = "SELECT concat(name, ' [', compression_codec, '] ', default_kind, ' ', default_expression, ' ', comment) " +
	"FROM system.columns WHERE database = currentDatabase() AND table = 't'"

const columnTTLRead = "SELECT arrayJoin(extractAll(create_table_query, '(`[a-z]+` [A-Za-z0-9]+[^`]*? TTL [^`]+?)(?:, |\\\\) ENGINE)')) " +
	"FROM system.tables WHERE database = currentDatabase() AND name = 't'"

// TestApplyClickHouseColumnStorageE2E applies column codecs and TTLs, applies
// the same schema again, which has to plan nothing although the server stores
// ZSTD as ZSTD(1) and an interval as toIntervalDay, then changes and removes
// each clause in place and applies again. Measured on master, the parser
// refuses CODEC and TTL with `unsupported column attribute`. The row written
// before the changes is kept, and a TTL on a key column is refused before any
// statement runs. Every apply passes --allow-value-rounding, because u turns
// from String into UInt64 over a row, and Ptah reads no values of text a
// change converts to a number.
func TestApplyClickHouseColumnStorageE2E(t *testing.T) {
	c := qt.New(t)
	tests := []struct {
		server string
		url    string
	}{
		{server: "current", url: dbtarget.URL(c, dbtarget.ClickHouse)},
		{server: "24.10", url: dbtarget.URL(c, dbtarget.ClickHouse2410)},
	}
	for _, test := range tests {
		t.Run(test.server, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, test.url, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			file := filepath.Join(c.TempDir(), "schema.sql")
			args := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve", "--allow-value-rounding"}
			apply := func(schema string) [2]string {
				c.Helper()
				c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
				applied := runPtahIn(c, args...)
				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				again := runPtahIn(c, args...)
				c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
				return [2]string{applied.Stdout, again.Stdout}
			}

			created := apply(clickHouseColumnStorageSchema)
			conn := connectDevDialect(c, database)
			_, err := conn.ExecContext(c.Context(), "INSERT INTO t (id, d, m, f, u, s) VALUES (7, now(), 8, 1.5, '7', 'x')")
			c.Assert(err, qt.IsNil)
			createdRead := catalogReadBack(c, database, []string{columnStorageRead, columnTTLRead})
			changed := apply(clickHouseColumnStorageSchemaChanged)
			changedRead := catalogReadBack(c, database, []string{columnStorageRead, columnTTLRead, "SELECT concat(toString(id), ' ', toString(n), ' ', s, ' ', toString(u)) FROM t"})
			c.Assert(os.WriteFile(file, []byte(clickHouseColumnStorageKeyTTL), 0o600), qt.IsNil)
			refused := runPtahIn(c, args...)
			refusedRead := catalogReadBack(c, database, []string{columnStorageRead, columnTTLRead})

			synced := "Schema is synced, no changes to be made.\n"
			c.Assert(created[0], qt.Contains, "  `f` Float32 CODEC(Gorilla) TTL d + INTERVAL 2 DAY,\n")
			c.Assert(created[1], qt.Equals, synced)
			c.Assert(createdRead[0], qt.DeepEquals, []string{
				"d []   ",
				"f [CODEC(" + gorilla(test.server) + ")]   ",
				"id [CODEC(Delta(8), ZSTD(1))]   ",
				"m []   ",
				"n [CODEC(ZSTD(1))] DEFAULT '1' n",
				"s []   ",
				"u [CODEC(ZSTD(1))]   ",
			})
			c.Assert(createdRead[1], qt.DeepEquals, []string{"`f` Float32 CODEC(" + gorilla(test.server) + ") TTL d + toIntervalDay(2)", "`m` Int64 TTL d + toIntervalDay(1)"})
			for _, statement := range []string{
				"ALTER TABLE `t` MODIFY COLUMN `f` REMOVE CODEC;\n",
				"ALTER TABLE `t` MODIFY COLUMN `f` REMOVE TTL;\n",
				"ALTER TABLE `t` MODIFY COLUMN `id` CODEC(LZ4);\n",
				"ALTER TABLE `t` MODIFY COLUMN `m` Int64 TTL d + INTERVAL 3 DAY;\n",
				"ALTER TABLE `t` MODIFY COLUMN `n` REMOVE CODEC;\n",
				"ALTER TABLE `t` MODIFY COLUMN `s` CODEC(ZSTD(2));\n",
				"ALTER TABLE `t` MODIFY COLUMN `s` String TTL d + INTERVAL 4 DAY;\n",
				"ALTER TABLE `t` ADD COLUMN `w` Int32 CODEC(LZ4) TTL d + INTERVAL 5 DAY;\n",
			} {
				c.Assert(changed[0], qt.Contains, statement)
			}
			// T64 fits a UInt64 and not a String, so it is set after the type
			// change. The held codec is removed before it, because a held codec
			// the new type cannot take makes the server refuse the type change.
			c.Assert(changed[0], qt.Matches, "(?s).*\n"+
				"ALTER TABLE `t` MODIFY COLUMN `u` REMOVE CODEC;\n.*"+
				"ALTER TABLE `t` MODIFY COLUMN `u` UInt64;\n.*"+
				"ALTER TABLE `t` MODIFY COLUMN `u` CODEC\\(T64, ZSTD\\(1\\)\\);\n.*")
			c.Assert(changed[1], qt.Equals, synced)
			c.Assert(changedRead, qt.DeepEquals, [][]string{
				{"d []   ", "f []   ", "id [CODEC(LZ4)]   ", "m []   ", "n [] DEFAULT '1' n", "s [CODEC(ZSTD(2))]   ", "u [CODEC(T64, ZSTD(1))]   ", "w [CODEC(LZ4)]   "},
				{"`m` Int64 TTL d + toIntervalDay(3)", "`s` String CODEC(ZSTD(2)) TTL d + toIntervalDay(4)", "`w` Int32 CODEC(LZ4) TTL d + toIntervalDay(5)"},
				{"7 1 x 7"},
			})
			c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
			c.Assert(refused.Stderr, qt.Contains, "column d has a TTL and a key of its table reads it")
			c.Assert(refusedRead, qt.DeepEquals, changedRead[:2])
		})
	}
}

// gorilla is how a release line prints a Gorilla codec declared without its
// width on a Float32: 24.10 keeps it as written, and later lines fill in the
// width.
func gorilla(server string) string {
	return map[string]string{"24.10": "Gorilla", "current": "Gorilla(4)"}[server]
}
