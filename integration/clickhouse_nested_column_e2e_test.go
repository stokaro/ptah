//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/dbtarget"
)

// nestedServers are the ClickHouse lines the Nested tests run on. element is a
// key over an element of the Tuple column t in the spelling the line accepts:
// 24.10 answers t.x with `Missing columns`.
func nestedServers(c *qt.C) []struct{ name, url, element string } {
	return []struct{ name, url, element string }{
		{name: "current", url: dbtarget.URL(c, dbtarget.ClickHouse), element: "t.x"},
		{name: "24.10", url: dbtarget.URL(c, dbtarget.ClickHouse2410), element: "t.1"},
	}
}

const nestedColumnsRead = "SELECT concat(name, ' ', type) FROM system.columns " +
	"WHERE database = currentDatabase() AND table = 'events'"

// nestedMigrationSQL is the text of the one file of dir that pattern names,
// without comments and blank lines.
func nestedMigrationSQL(c *qt.C, dir, pattern string) string {
	c.Helper()
	files, err := filepath.Glob(filepath.Join(dir, pattern))
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
	content, err := os.ReadFile(files[0])
	c.Assert(err, qt.IsNil)
	return strings.TrimSpace(sqlutil.StripComments(string(content)))
}

// TestApplyClickHouseNestedColumnE2E applies a table with a Nested column, a
// key, an index and a CHECK over its parts, and a materialized view whose
// column list has the same Nested column. ClickHouse stores each element as an
// array column of its own, and the second apply has to plan nothing. An added,
// changed and removed element then change that one column, and the rows of the
// table stay. Without the split, each apply plans to add the column the table
// holds in parts, which the server refuses, and to drop its parts.
func TestApplyClickHouseNestedColumnE2E(t *testing.T) {
	c := qt.New(t)
	const synced = "Schema is synced, no changes to be made.\n"
	for _, server := range nestedServers(c) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, server.url, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			file := filepath.Join(c.TempDir(), "schema.sql")
			apply := func(tags string) [2]string {
				c.Helper()
				schema := "CREATE TABLE events (id UInt64, t Tuple(x String, y UInt8), tags " + tags + " COMMENT 'pairs',\n" +
					"INDEX by_name tags.name TYPE bloom_filter GRANULARITY 1, CONSTRAINT short CHECK length(tags.name) < 9\n" +
					") ENGINE = MergeTree ORDER BY (id, " + server.element + ", tags.key);\n" +
					"CREATE MATERIALIZED VIEW copied (id UInt64, tags Nested(name String, key UInt32)) ENGINE = MergeTree ORDER BY id AS\n" +
					"SELECT id, tags.name, tags.key FROM events;\n"
				c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
				var output [2]string
				for i := range output {
					applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")
					c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
					output[i] = applied.Stdout
				}
				return output
			}

			created := apply("Nested(name String, -- the name\n key UInt32, value UInt8)")
			conn := connectDevDialect(c, database)
			_, err := conn.ExecContext(c.Context(), "INSERT INTO events VALUES (1, ('a', 2), ['b', 'c'], [3, 4], [5, 6])")
			c.Assert(err, qt.IsNil)
			added := apply("Nested(name String, key UInt32, value UInt8, extra LowCardinality(String))")
			changed := apply("Nested(name String, key UInt32, value UInt16, extra LowCardinality(String))")
			removed := apply("Nested(name String, key UInt32, value UInt16)")
			held := catalogReadBack(c, database, []string{nestedColumnsRead, "SELECT toString(tuple(*)) FROM events"})

			c.Assert(created[1], qt.Equals, synced)
			c.Assert(added[0], qt.Contains, "ALTER TABLE `events` ADD COLUMN `tags.extra` Array(LowCardinality(String)) COMMENT 'pairs';\n")
			c.Assert(added[0], qt.Not(qt.Contains), "DROP")
			c.Assert(added[1], qt.Equals, synced)
			c.Assert(changed[0], qt.Contains, "ALTER TABLE `events` MODIFY COLUMN `tags.value` Array(UInt16);\n")
			c.Assert(changed[1], qt.Equals, synced)
			c.Assert(removed[0], qt.Contains, "ALTER TABLE `events` DROP COLUMN `tags.extra`;\n")
			c.Assert(removed[1], qt.Equals, synced)
			c.Assert(held, qt.DeepEquals, [][]string{
				{
					"id UInt64", "t Tuple(x String, y UInt8)",
					"tags.key Array(UInt32)", "tags.name Array(String)", "tags.value Array(UInt16)",
				},
				{"(1,('a',2),['b','c'],[3,4],[5,6])"},
			})
		})
	}
}

// TestApplyClickHouseExcludedNestedColumnE2E leaves a Nested column out of an
// apply whose file declares it with other elements, declares it as an array, or
// does not have it. The database holds the column in parts with rows in them, and
// each run keeps the parts, their index and the rows. An exclusion that took
// out the declared column alone would drop both parts.
func TestApplyClickHouseExcludedNestedColumnE2E(t *testing.T) {
	c := qt.New(t)
	for _, server := range nestedServers(c) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, server.url, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			file := filepath.Join(c.TempDir(), "schema.sql")
			apply := func(columns string, flags ...string) {
				c.Helper()
				schema := "CREATE TABLE events (id UInt64" + columns + ") ENGINE = MergeTree ORDER BY id;\n"
				c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
				applied := runPtahIn(c, append([]string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}, flags...)...)
				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			}
			apply(", tags Nested(name String, value UInt8), INDEX by_name tags.name TYPE bloom_filter GRANULARITY 1")
			_, err := connectDevDialect(c, database).ExecContext(c.Context(), "INSERT INTO events VALUES (1, ['a'], [2])")
			c.Assert(err, qt.IsNil)

			apply(", tags Nested(name String, value UInt16, extra String), k1 UInt8", "--exclude", "events.tags")
			apply(", `tags.name` Array(String), k1 UInt8, k2 UInt8", "--exclude", "events.tags")
			apply(", k1 UInt8, k2 UInt8, k3 UInt8", "--exclude", "events.tags")

			c.Assert(catalogReadBack(c, database, []string{
				nestedColumnsRead,
				"SELECT toString((tags.name, tags.value)) FROM events",
				"SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 'events'",
			}), qt.DeepEquals, [][]string{
				{"id UInt64", "k1 UInt8", "k2 UInt8", "k3 UInt8", "tags.name Array(String)", "tags.value Array(UInt8)"},
				{"(['a'],[2])"},
				{"by_name"},
			})
		})
	}
}

// TestApplyClickHouseNestedColumnKeptWholeE2E applies a Nested column in a
// session with flatten_nested = 0, which keeps it as one column. The comparison
// reads the shape the table holds, so it plans nothing in this session and in
// one with the default setting, and an added element changes the one column.
func TestApplyClickHouseNestedColumnKeptWholeE2E(t *testing.T) {
	c := qt.New(t)
	for _, server := range nestedServers(c) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, server.url, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			file := filepath.Join(c.TempDir(), "schema.sql")
			apply := func(url, tags string) string {
				c.Helper()
				schema := "CREATE TABLE events (id UInt64, tags " + tags + ") ENGINE = MergeTree ORDER BY id;\n"
				c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
				applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--auto-approve")
				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				return applied.Stdout
			}
			whole := database + "?flatten_nested=0"

			apply(whole, "Nested(name String)")
			again := apply(whole, "Nested(name String)")
			againByDefault := apply(database, "Nested(name String)")
			widened := apply(whole, "Nested(name String, value UInt8)")

			c.Assert(again, qt.Equals, "Schema is synced, no changes to be made.\n")
			c.Assert(againByDefault, qt.Equals, again)
			c.Assert(widened, qt.Contains, "ALTER TABLE `events` MODIFY COLUMN `tags` Nested(name String, value UInt8);\n")
			c.Assert(catalogReadBack(c, database, []string{nestedColumnsRead}), qt.DeepEquals, [][]string{
				{"id UInt64", "tags Nested(name String, value UInt8)"},
			})
		})
	}
}

// TestGenerateClickHouseNestedColumnMigrationE2E generates a migration for an
// added element of a Nested column that a Go struct declares for ClickHouse, with
// a CHECK over a part, and the struct of the table embeds. The migration adds one column, its down file drops it, and
// the row holds the same pairs after both. The CHECK is one constraint of the
// table, so no part gets one of its own.
func TestGenerateClickHouseNestedColumnMigrationE2E(t *testing.T) {
	c := qt.New(t)
	for _, server := range nestedServers(c) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, server.url, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			entities, migrations := c.TempDir(), c.TempDir()
			declare := func(nested string) {
				c.Helper()
				source := "package entities\n\n" +
					"type Tagged struct {\n" +
					"\t//ptah:schema:field name=\"tags\" type=\"JSONB\" platform.clickhouse.type=\"" + nested + "\" not_null=\"true\" check=\"length(tags.name) < 5\"\n\tTags string\n" +
					"}\n\n" +
					"//ptah:schema:table name=\"events\" platform.clickhouse.engine=\"MergeTree\" platform.clickhouse.order_by=\"(id, tags.value)\"\n" +
					"type Event struct {\n" +
					"\t//ptah:schema:field name=\"id\" type=\"UInt64\" not_null=\"true\"\n\tID uint64\n" +
					"\t//ptah:embedded mode=\"inline\"\n\tTagged\n" +
					"}\n"
				c.Assert(os.WriteFile(filepath.Join(entities, "event.go"), []byte(source), 0o600), qt.IsNil)
			}
			run := func(args ...string) string {
				c.Helper()
				result := runPtahIn(c, append(args, "--db-url", database)...)
				c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
				return result.Stdout
			}

			declare("Nested(name String, value UInt32)")
			run("schema", "apply", "--root-dir", entities, "--auto-approve")
			conn := connectDevDialect(c, database)
			_, err := conn.ExecContext(c.Context(), "INSERT INTO events VALUES (1, ['a'], [2])")
			c.Assert(err, qt.IsNil)
			unchanged := run("migrations", "generate", "--root-dir", entities, "--migrations-dir", migrations, "--name", "none")
			declare("Nested(extra String, name String, value UInt32)")
			run("migrations", "generate", "--root-dir", entities, "--migrations-dir", migrations, "--name", "extra")
			up := nestedMigrationSQL(c, migrations, "*_extra.up.sql")
			down := nestedMigrationSQL(c, migrations, "*_extra.down.sql")
			run("migrations", "up", "--migrations-dir", migrations)
			drift := run("schema", "drift", "--root-dir", entities)
			widened := catalogReadBack(c, database, []string{nestedColumnsRead})
			run("migrations", "down", "--migrations-dir", migrations, "--limit", "1", "--confirm")
			restored := catalogReadBack(c, database, []string{nestedColumnsRead, "SELECT toString(tuple(*)) FROM events"})

			c.Assert(unchanged, qt.Contains, "no migration files generated")
			c.Assert(up, qt.Equals, "ALTER TABLE `events` ADD COLUMN `tags.extra` Array(String);")
			c.Assert(down, qt.Equals, "ALTER TABLE `events` DROP COLUMN `tags.extra`;")
			c.Assert(drift, qt.Contains, "No schema drift detected.")
			c.Assert(widened, qt.DeepEquals, [][]string{{
				"id UInt64", "tags.extra Array(String)", "tags.name Array(String)", "tags.value Array(UInt32)",
			}})
			c.Assert(restored, qt.DeepEquals, [][]string{
				{"id UInt64", "tags.name Array(String)", "tags.value Array(UInt32)"},
				{"(1,['a'],[2])"},
			})
		})
	}
}
