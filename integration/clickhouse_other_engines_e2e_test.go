//go:build integration

package integration_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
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

			// The export holds [HIDDEN] where the server hides a credential, and
			// another server would take the text for the password.
			other := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			masked := runPtahIn(c, "schema", "apply", "--db-url", other, "--schema-file", writtenSchema(c, exported.Stdout), "--auto-approve")
			c.Assert(masked.ExitCode, qt.Equals, 2, historyComment(masked))
			c.Assert(masked.Stderr, qt.Contains, "a definition holds [HIDDEN] in place of a secret: table bucket;")
			copied := runPtahIn(c, "schema", "apply", "--db-url", other, "--to", url, "--auto-approve")
			c.Assert(copied.ExitCode, qt.Equals, 2, historyComment(copied))
			c.Assert(copied.Stderr, qt.Contains, "a definition holds [HIDDEN] in place of a secret: table bucket;")
			c.Assert(catalogReadBack(c, other, []string{"SELECT toString(count()) FROM system.tables WHERE database = currentDatabase() AND name NOT LIKE 'ptah%'"}),
				qt.DeepEquals, [][]string{{"0"}})

			// Another database made from the same file holds its own name where
			// this one holds its own, and the two are one schema.
			written := strings.NewReplacer("//[HIDDEN]@", "//u:"+"S3cretKey@", "[HIDDEN]", "S3cretKey").Replace(exported.Stdout)
			second := runPtahIn(c, "schema", "apply", "--db-url", other, "--schema-file", writtenSchema(c, written), "--auto-approve")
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

// The server fills in the format of a file it was not told, evaluates a call among
// the arguments, and writes the name of the database for an empty one. The first
// and the last are no difference. A computed argument is reported, and the plan
// of another table goes on.
func TestClickHouseEngineArgumentsTheServerFillsInE2E(t *testing.T) {
	const declared = "CREATE TABLE l (id UInt64) ENGINE = MergeTree ORDER BY id;\n" +
		"CREATE TABLE keyed (id UInt64) ENGINE = S3('http://localhost:9999/bucket/a.csv', 'AKIA', 'S3cretKey');\n" +
		"CREATE TABLE unsigned (id UInt64) ENGINE = S3('http://localhost:9999/bucket/a.tsv', NOSIGN);\n" +
		"CREATE TABLE page (id UInt64) ENGINE = URL('http://localhost:9999/a.csv');\n" +
		"CREATE TABLE buf (id UInt64) ENGINE = Buffer('', 'l', 1, 1, 10, 10, 100, 100, 1000);\n"
	const computed = "CREATE TABLE built (id UInt64) ENGINE = URL(concat('http://localhost:9999/', 'a.csv'), 'CSV');\n"
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			url := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			apply := func(schema string) clirun.Result {
				result := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", writtenSchema(c, schema), "--auto-approve")
				c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
				return result
			}
			apply(declared + computed)

			c.Assert(apply(declared+computed).Stderr, qt.Contains, "the engine was not compared: the declaration computes an argument of the engine")
			changed := apply(strings.Replace(declared+computed, "l (id UInt64)", "l (id UInt64, z Int32)", 1))

			c.Assert(changed.Stdout, qt.Contains, "ALTER TABLE `l` ADD COLUMN `z` Int32")
			c.Assert(changed.Stdout, qt.Not(qt.Contains), "CREATE TABLE")
			undecided := strings.Split(changed.Stderr, "the engine was not compared")
			c.Assert(undecided, qt.HasLen, 2, historyComment(changed))
			c.Assert(undecided[0], qt.Contains, "built")
			moved := runPtahIn(c, "schema", "apply", "--db-url", url, "--auto-approve", "--schema-file",
				writtenSchema(c, strings.Replace(declared, "a.tsv", "b.tsv", 1)))
			c.Assert(moved.ExitCode, qt.Equals, 2, historyComment(moved))
			c.Assert(moved.Stderr, qt.Contains, "Ptah does not create table unsigned again, because it does not copy the rows of its engine")
		})
	}
}

// A rehearsal leaves a table that no schema declares out of what it creates on
// the dev database: the guard refuses a Distributed engine there, and a table with
// a credential would be created with [HIDDEN] for it. A plan that changes such a
// table is refused with the way to leave it out.
func TestClickHouseRehearsalBesideTablesOfOtherEnginesE2E(t *testing.T) {
	const wider = "CREATE TABLE l (id UInt64, z Int32) ENGINE = MergeTree ORDER BY id;\n"
	const distributed = "CREATE TABLE dist (id UInt64, z Int32) ENGINE = Distributed('default', currentDatabase(), 'l');\n"
	native := func(url, dev, schema string, extra ...string) []string {
		return append([]string{"schema", "apply", "--db-url", url, "--schema-file", schema, "--dev-url", dev, "--auto-approve"}, extra...)
	}
	compat := func(url, dev, schema string, extra ...string) []string {
		return append([]string{"schema", "apply", "--url", url, "--to", "file://" + schema, "--dev-url", dev, "--auto-approve"}, extra...)
	}
	for _, line := range storedViewLines {
		for _, surface := range []struct {
			name   string
			binary clirun.Target
			args   func(url, dev, schema string, extra ...string) []string
			env    []string
		}{
			{name: "ptah", binary: clirun.Ptah, args: native},
			{name: "ptah with trusted SQL", binary: clirun.Ptah, args: native, env: []string{"PTAH_TRUST_REPLAY_SQL=1"}},
			{name: "ptah-compat", binary: clirun.Compat, args: compat},
		} {
			t.Run(line.name+"/"+surface.name, func(t *testing.T) {
				c := qt.New(t)
				url := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
				dev := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
				home := c.TempDir()
				env := append([]string{"HOME=" + home, "LocalAppData=" + home}, surface.env...)
				run := func(schema string, extra ...string) clirun.Result {
					return clirun.Run(c, surface.binary, clirun.Options{Dir: c.TempDir(), Env: env}, surface.args(url, dev, writtenSchema(c, schema), extra...)...)
				}
				conn := connectDevDialect(c, url)
				for _, statement := range []string{
					"CREATE TABLE l (id UInt64) ENGINE = MergeTree ORDER BY id",
					"CREATE TABLE dist (id UInt64) ENGINE = Distributed('default', currentDatabase(), 'l')",
					"CREATE TABLE bucket (id UInt64) ENGINE = S3('http://localhost:9999/bucket/x.csv', 'AKIA', 'S3cretKey', 'CSV')",
				} {
					_, err := conn.ExecContext(c.Context(), statement)
					c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
				}

				applied := run(wider)

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, "ALTER TABLE `l` ADD COLUMN `z` Int32")
				c.Assert(catalogReadBack(c, url, []string{"SELECT name FROM system.tables WHERE database = currentDatabase() AND name NOT LIKE 'ptah%' AND name NOT LIKE 'atlas%'"}),
					qt.DeepEquals, [][]string{{"bucket", "dist", "l"}})
			})
		}
		t.Run(line.name+"/a plan that changes one", func(t *testing.T) {
			c := qt.New(t)
			url := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dev := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", writtenSchema(c, wider+strings.Replace(distributed, ", z Int32", "", 1)), "--auto-approve")
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))

			refused := runPtahIn(c, native(url, dev, writtenSchema(c, wider+distributed))...)
			left := runPtahIn(c, native(url, dev, writtenSchema(c, wider+distributed), "--exclude", "dist")...)

			c.Assert(refused.ExitCode, qt.Equals, 2, historyComment(refused))
			c.Assert(refused.Stderr, qt.Contains, "refuses DISTRIBUTED table engine")
			c.Assert(refused.Stderr, qt.Contains, "; leave the table out of the run with --exclude dist")
			c.Assert(left.ExitCode, qt.Equals, 0, historyComment(left))
		})
	}
}

// An undeclared table on another engine stays. Inspection exports the local
// dictionary and reports the table function. Neither name is free for a table.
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
			c.Assert(exported.ExitCode, qt.Equals, 0, historyComment(exported))
			c.Assert(exported.Stdout, qt.Contains, "CREATE TABLE `sink`")
			c.Assert(exported.Stdout, qt.Contains, "CREATE DICTIONARY ")
			c.Assert(exported.Stdout, qt.Contains, "`words`")
			c.Assert(exported.Stderr, qt.Contains, "note: 1 table this read does not describe:")
			c.Assert(function.ExitCode, qt.Equals, 2, historyComment(function))
			c.Assert(function.Stderr, qt.Contains, "called: the server states no engine for it, as for a table created AS a table function")
			c.Assert(dictionary.ExitCode, qt.Equals, 2, historyComment(dictionary))
			c.Assert(dictionary.Stderr, qt.Contains, "a dictionary has that name")
			c.Assert(catalogReadBack(c, url, []string{"SELECT name FROM system.tables WHERE database = currentDatabase() AND name NOT LIKE 'ptah%'"}),
				qt.DeepEquals, [][]string{{"called", "l", "sink", "words"}})
		})
	}
}
