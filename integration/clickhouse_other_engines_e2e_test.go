//go:build integration

package integration_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// otherEngineTables declares a table on each kind of engine that keeps no rows
// on the server, or keeps them in a form of its own. The server connects to
// nothing when it creates them.
const otherEngineTables = "CREATE TABLE l (id UInt64, s String) ENGINE = MergeTree ORDER BY id;\n" +
	"CREATE TABLE dist (id UInt64) ENGINE = Distributed(default, currentDatabase(), l, rand());\n" +
	"CREATE TABLE buf (id UInt64) ENGINE = Buffer(currentDatabase(), l, 16, 10, 100, 10000, 1000000, 10000000, 100000000);\n" +
	"CREATE TABLE merged (id UInt64) ENGINE = Merge(currentDatabase(), '^l$');\n" +
	"CREATE TABLE sink (id UInt64 COMMENT 'key', CONSTRAINT c CHECK id > 0) ENGINE = Null COMMENT 'dropped';\n" +
	"CREATE TABLE queue (id UInt64) ENGINE = Kafka SETTINGS kafka_broker_list = 'h:9092', kafka_topic_list = 't', kafka_group_name = 'g', kafka_format = 'JSONEachRow';\n" +
	"CREATE TABLE seen (id UInt64) ENGINE = Set;\n" +
	"CREATE TABLE joined (id UInt64, v String) ENGINE = Join(ANY, LEFT, id) SETTINGS persistent = 1;\n" +
	"CREATE TABLE rocks (id UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY id;\n" +
	"CREATE TABLE kv (id UInt64, v String) ENGINE = Redis('h:1', 0, 'S3cretKey') PRIMARY KEY id;\n" +
	"CREATE TABLE remote_file (id UInt64) ENGINE = URL('http://u:" + "S3cretKey@localhost:9999/x.csv', CSV);\n" +
	"CREATE TABLE bucket (id UInt64) ENGINE = S3('http://localhost:9999/bucket/x.csv', 'AKIA', 'S3cretKey', 'CSV') SETTINGS s3_truncate_on_insert = 1;\n" +
	"CREATE TABLE file (id UInt64) ENGINE = File(CSV);\n"

// Ptah reads a table on every engine by the clause the server prints for it, so a
// schema that declares one settles, from its own text and from an export of the
// database. The columns change on the engines whose ALTER TABLE changes them, and
// the change is refused by name on the others.
func TestClickHouseTablesOfOtherEnginesE2E(t *testing.T) {
	const synced = "Schema is synced, no changes to be made.\n"
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			url := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			apply := func(schema string) string {
				result := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", writtenSchema(c, schema), "--auto-approve")
				c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
				return result.Stdout
			}
			apply(otherEngineTables)

			c.Assert(apply(otherEngineTables), qt.Equals, synced)
			exported := runPtahIn(c, "schema", "inspect", "--db-url", url, "--format", "sql")
			c.Assert(exported.ExitCode, qt.Equals, 0, historyComment(exported))
			c.Assert(strings.Count(exported.Stdout, "CREATE TABLE"), qt.Equals, 13)
			c.Assert(exported.Stdout+exported.Stderr, qt.Not(qt.Contains), "S3cret")
			c.Assert(apply(exported.Stdout), qt.Equals, synced)

			// Another database made from the same file holds its own name where
			// this one holds its own, and the two are one schema.
			other := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			second := runPtahIn(c, "schema", "apply", "--db-url", other, "--schema-file", writtenSchema(c, exported.Stdout), "--auto-approve")
			c.Assert(second.ExitCode, qt.Equals, 0, historyComment(second))
			compared := runPtahIn(c, "schema", "diff", "--from", url, "--to", other)
			c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))
			c.Assert(compared.Stdout, qt.Equals, "Schemas are synced, no changes to be made.\n")

			wider := strings.NewReplacer("dist (", "dist (z Int32 DEFAULT 5, ", "buf (", "buf (z Int32, ",
				"merged (", "merged (z Int32, ", "sink (", "sink (z Int32, ").Replace(otherEngineTables)
			c.Assert(apply(wider), qt.Not(qt.Equals), synced)
			c.Assert(apply(wider), qt.Equals, synced)
			c.Assert(apply(otherEngineTables), qt.Not(qt.Equals), synced)
			c.Assert(apply(otherEngineTables), qt.Equals, synced)

			refused := runPtahIn(c, "schema", "apply", "--db-url", url, "--auto-approve", "--schema-file",
				writtenSchema(c, strings.Replace(otherEngineTables, "kv (id UInt64", "kv (z Int32, id UInt64", 1)))
			c.Assert(refused.ExitCode, qt.Equals, 2, historyComment(refused))
			c.Assert(refused.Stderr, qt.Contains, "the columns of kv change (z): ClickHouse has no ALTER TABLE that changes the columns of a table of the engine Redis")
			c.Assert(refused.Stderr, qt.Not(qt.Contains), "S3cret")
		})
	}
}

// A table on another engine that the schema does not declare stays, and the run
// names it. A table the server states no engine for, and a dictionary, are not
// read: an export names each, and a declaration of one is refused with the reason
// instead of planned as a CREATE TABLE the server rejects.
func TestClickHouseUndeclaredTablesOfOtherEnginesE2E(t *testing.T) {
	const declared = "CREATE TABLE l (id UInt64, s String) ENGINE = MergeTree ORDER BY id;\n"
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			url := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", writtenSchema(c, declared), "--auto-approve")
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			conn := connectDevDialect(c, url)
			for _, statement := range []string{
				"CREATE TABLE sink (id UInt64) ENGINE = Null",
				"CREATE TABLE called AS url('http://localhost:9999/x.csv', CSV, 'id UInt64')",
				"CREATE DICTIONARY words (id UInt64, s String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'l')) LAYOUT(FLAT()) LIFETIME(0)",
			} {
				_, err := conn.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}

			kept := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", writtenSchema(c, declared), "--auto-approve")
			exported := runPtahIn(c, "schema", "inspect", "--db-url", url, "--format", "sql")
			function := runPtahIn(c, "schema", "apply", "--db-url", url, "--auto-approve", "--schema-file", writtenSchema(c, declared+"CREATE TABLE called (id UInt64) ENGINE = Null;\n"))
			dictionary := runPtahIn(c, "schema", "apply", "--db-url", url, "--auto-approve", "--schema-file", writtenSchema(c, declared+"CREATE TABLE words (id UInt64) ENGINE = Null;\n"))

			c.Assert(kept.ExitCode, qt.Equals, 0, historyComment(kept))
			c.Assert(kept.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			c.Assert(kept.Stderr, qt.Contains, "sink: the schema does not declare it, and Ptah drops no table of the engine Null for that reason")
			c.Assert(exported.Stdout, qt.Contains, "CREATE TABLE `sink`")
			c.Assert(exported.Stderr, qt.Contains, "note: 2 tables this read does not describe:")
			c.Assert(function.ExitCode, qt.Equals, 2, historyComment(function))
			c.Assert(function.Stderr, qt.Contains, "called: the server states no engine for it, as for a table created AS a table function")
			c.Assert(dictionary.ExitCode, qt.Equals, 2, historyComment(dictionary))
			c.Assert(dictionary.Stderr, qt.Contains, "words: it is a dictionary, which Ptah does not model")
			c.Assert(catalogReadBack(c, url, []string{"SELECT name FROM system.tables WHERE database = currentDatabase() AND name NOT LIKE 'ptah%'"}),
				qt.DeepEquals, [][]string{{"called", "l", "sink", "words"}})
		})
	}
}
