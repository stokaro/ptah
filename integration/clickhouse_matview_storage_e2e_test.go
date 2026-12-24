//go:build integration

package integration_test

import (
	"cmp"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// clickHouseViewStorageFixture is a scratch database holding three
// materialized views over one source: plain, stored the way Ptah creates every
// view; keyed, stored with ORDER BY c; and routed, which sends its rows to
// another table with TO. It returns the database URL and its name.
func clickHouseViewStorageFixture(c *qt.C) (url, database string) {
	c.Helper()
	url = createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	conn := connectDevDialect(c, url)
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT currentDatabase()").Scan(&database), qt.IsNil)
	for _, statement := range []string{
		"CREATE TABLE src (id UInt64, c UInt64) ENGINE = MergeTree ORDER BY id",
		"CREATE TABLE dst (c UInt64) ENGINE = MergeTree ORDER BY c",
		"CREATE MATERIALIZED VIEW plain ENGINE = MergeTree ORDER BY tuple() AS SELECT c FROM " + database + ".src",
		"CREATE MATERIALIZED VIEW keyed ENGINE = MergeTree ORDER BY c AS SELECT c FROM " + database + ".src",
		"CREATE MATERIALIZED VIEW routed TO " + database + ".dst AS SELECT c FROM " + database + ".src",
	} {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	return url, database
}

// A view stored any way but Ptah's default is described with the clause the
// server stores, so `schema drift` against the description finds nothing, and
// reports nothing it could not decide. Described with the default instead, the
// view loses its engine and key to the next replacement.
func TestClickHouseViewStorageReadsBackE2E(t *testing.T) {
	c := qt.New(t)
	url, _ := clickHouseViewStorageFixture(c)

	inspected := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", url, "--format", "sql")

	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Contains, "CREATE MATERIALIZED VIEW `keyed` ENGINE = MergeTree ORDER BY c SETTINGS index_granularity = 8192 AS\nSELECT c FROM src\n;")
	c.Assert(inspected.Stdout, qt.Contains, "CREATE MATERIALIZED VIEW `plain` ENGINE = MergeTree ORDER BY tuple() AS\nSELECT c FROM src\n;")
	c.Assert(inspected.Stdout, qt.Contains, "CREATE MATERIALIZED VIEW `routed` TO `dst` AS\nSELECT c FROM src\n;")
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "view-storage")
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(inspected.Stdout), 0o600), qt.IsNil)

	drift := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "drift", "--db-url", url, "--schema-file", schema)

	c.Assert(drift.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", drift.Stdout, drift.Stderr))
	c.Assert(drift.Stdout, qt.Equals, "No schema drift detected.\n")
	c.Assert(drift.Stderr, qt.Not(qt.Contains), "view-storage")
}

// storedViewLines are the release lines a view's storage is read on.
var storedViewLines = []struct {
	name   string
	engine dbtarget.Engine
}{
	{"26.11", dbtarget.ClickHouse},
	{"24.10", dbtarget.ClickHouse2410},
}

// A file states every clause of a view's own storage, and the server the view
// is created on stores each one, in its own order and spelling. The next plan
// against the same file finds nothing to do, and a file that changes a clause
// is reported undecided with both statements, since a replacement would drop
// the rows the view holds.
func TestClickHouseViewStorageAppliesFromASchemaFileE2E(t *testing.T) {
	const source = "CREATE TABLE src (id UInt64, a Array(UInt64), d Date) ENGINE = MergeTree ORDER BY id;\n"
	const query = " AS SELECT id, a, d FROM src;\n"
	const storage = "ENGINE = ReplacingMergeTree(d) ORDER BY (id, a[1]) PRIMARY KEY id PARTITION BY toYYYYMM(d) TTL d + INTERVAL 1 DAY SETTINGS index_granularity = 4096"
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			url := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			stated := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(stated, []byte(source+"CREATE MATERIALIZED VIEW mv "+storage+query), 0o600), qt.IsNil)
			moved := filepath.Join(c.TempDir(), "moved.sql")
			c.Assert(os.WriteFile(moved, []byte(source+"CREATE MATERIALIZED VIEW mv "+
				strings.Replace(storage, "ReplacingMergeTree(d)", "MergeTree", 1)+query), 0o600), qt.IsNil)
			apply := func(file string) []string {
				return []string{"schema", "apply", "--db-url", url, "--schema-file", file, "--auto-approve"}
			}

			applied := runPtahIn(c, apply(stated)...)
			stored := catalogReadBack(c, url, []string{
				"SELECT replaceRegexpOne(create_table_query, '(?s)^.* (ENGINE = .*) AS SELECT .*$', '\\\\1') FROM system.tables WHERE database = currentDatabase() AND name = 'mv'",
			})
			again := runPtahIn(c, apply(stated)...)
			drift := runPtahIn(c, "schema", "drift", "--db-url", url, "--schema-file", moved)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(stored, qt.DeepEquals, [][]string{{"ENGINE = ReplacingMergeTree(d) PARTITION BY toYYYYMM(d) PRIMARY KEY id " +
				"ORDER BY (id, a[1]) TTL d + toIntervalDay(1) SETTINGS index_granularity = 4096"}})
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
			c.Assert(drift.ExitCode, qt.Equals, 1, historyComment(drift))
			c.Assert(drift.Stdout, qt.Contains, "ptah.run/clickhouse/view-storage")
			c.Assert(drift.Stderr, qt.Contains, "which differs in ENGINE; ClickHouse changes no view's storage in place", historyComment(drift))
		})
	}
}

// A sorting key that ends in a subscript or in an array ends before the clauses
// after it, for a table as for a view. Read as part of the key, or left out,
// the TTL and the settings are missing from the description, and an apply of
// the description to an empty database creates a table that keeps its rows for
// ever.
func TestClickHouseClausesAfterASubscriptedKeyReadBackE2E(t *testing.T) {
	const create = "CREATE TABLE events (id UInt64, tags Array(String), d Date) ENGINE = MergeTree " +
		"PARTITION BY [toYear(d)] ORDER BY tags[1] TTL d + INTERVAL 1 DAY SETTINGS index_granularity = 4096"
	// A rendered table also states its primary key, so the reads take the
	// clauses after the keys, and the keys without the parentheses 26.12 keeps
	// around a key of one element.
	storage := []string{
		"SELECT extract(engine_full, 'TTL .*$') FROM system.tables WHERE database = currentDatabase() AND name = 'events'",
		"SELECT arrayStringConcat(arrayMap(k -> trim(BOTH '()' FROM k), [partition_key, sorting_key, primary_key]), ' ') FROM system.tables WHERE database = currentDatabase() AND name = 'events'",
	}
	want := [][]string{{"TTL d + toIntervalDay(1) SETTINGS index_granularity = 4096"}, {"[toYear(d)] tags[1] tags[1]"}}
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			database := func() string {
				return createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			}
			source, copied := database(), database()
			_, err := connectDevDialect(c, source).ExecContext(c.Context(), create)
			c.Assert(err, qt.IsNil)

			inspected := runPtahIn(c, "schema", "inspect", "--db-url", source, "--format", "sql")
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(inspected.Stdout), 0o600), qt.IsNil)
			applied := runPtahIn(c, "schema", "apply", "--db-url", copied, "--schema-file", schema, "--auto-approve")

			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(catalogReadBack(c, source, storage), qt.DeepEquals, want)
			c.Assert(catalogReadBack(c, copied, storage), qt.DeepEquals, want)
		})
	}
}

// inspectedWithChangedQuery inspects url as SQL and returns the description
// with the query of one view changed, written to a file. storage is the clause
// the description writes between the view's name and AS.
func inspectedWithChangedQuery(c *qt.C, url, view, storage string) string {
	c.Helper()
	inspected := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", url, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	head := "`" + view + "` " + storage + " AS\n"
	changed := strings.Replace(inspected.Stdout, head+"SELECT c FROM src", head+"SELECT c + 1 AS c FROM src", 1)
	c.Assert(changed, qt.Not(qt.Equals), inspected.Stdout)
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(changed), 0o600), qt.IsNil)
	return schema
}

// A changed query replaces a view that holds no rows of its own, or holds them
// the way Ptah creates every view, and the replacement creates it with the
// storage it had. A view that sends its rows to a table is created again with
// TO and the same table, whose rows stay.
func TestClickHouseChangedQueryReplacesAViewE2E(t *testing.T) {
	tests := []struct {
		view, storage string
		rows          [][]string
	}{
		{view: "plain", storage: "ENGINE = MergeTree ORDER BY tuple()", rows: [][]string{{}}},
		{view: "routed", storage: "TO `dst`", rows: [][]string{{"7"}}},
	}
	for _, test := range tests {
		t.Run(test.view, func(t *testing.T) {
			c := qt.New(t)
			url, _ := clickHouseViewStorageFixture(c)
			_, err := connectDevDialect(c, url).ExecContext(c.Context(), "INSERT INTO src VALUES (1, 7)")
			c.Assert(err, qt.IsNil)
			schema := inspectedWithChangedQuery(c, url, test.view, test.storage)

			applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", schema, "--auto-approve")
			drift := runPtahIn(c, "schema", "drift", "--db-url", url, "--schema-file", schema)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(catalogReadBack(c, url, []string{"SELECT toString(c) FROM " + test.view}), qt.DeepEquals, test.rows)
			c.Assert(drift.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(drift))
		})
	}
}

// rowsOfAView are storages a view keeps its own rows with, and what makes each
// one more than its CREATE statement says: nothing, a change of the table that
// holds the rows, and a column the query does not give. alter holds %s for that
// table.
var rowsOfAView = []struct {
	name, storage, alter string
	inspected, refusal   string
}{
	{
		name:      "an aggregating engine",
		storage:   "ENGINE = SummingMergeTree ORDER BY k",
		inspected: "CREATE MATERIALIZED VIEW `mv` ENGINE = SummingMergeTree ORDER BY k SETTINGS index_granularity = 8192 AS",
		refusal:   "materialized view mv keeps its rows in a table of its own",
	},
	{
		name:      "a TTL that compares columns named like clauses",
		storage:   "ENGINE = MergeTree PRIMARY KEY k ORDER BY tuple(k, settings) TTL d + INTERVAL 10 YEAR DELETE WHERE settings = 1 AND NOT empty(ttl)",
		inspected: "WHERE (settings = 1) AND (NOT empty(ttl)) SETTINGS index_granularity = 8192 AS",
		refusal:   "materialized view mv keeps its rows in a table of its own",
	},
	{
		name:      "an engine with a primary key alone",
		storage:   "(k UInt64, d DateTime, settings UInt8, ttl String) ENGINE = EmbeddedRocksDB PRIMARY KEY k",
		inspected: "CREATE MATERIALIZED VIEW `mv` ENGINE = EmbeddedRocksDB PRIMARY KEY k AS",
		refusal:   "materialized view mv keeps its rows in a table of its own",
	},
	{
		name:      "a table changed after the view was created",
		storage:   "ENGINE = MergeTree ORDER BY tuple()",
		alter:     "ALTER TABLE %s MODIFY TTL d + INTERVAL 10 YEAR",
		inspected: "CREATE MATERIALIZED VIEW `mv` ENGINE = MergeTree ORDER BY tuple() TTL d + toIntervalYear(10) SETTINGS index_granularity = 8192 AS",
		refusal:   "materialized view mv keeps its rows in a table of its own",
	},
}

// The rows of a view that keeps them in a table of its own survive a changed
// query: the apply is refused before any statement runs. The description it
// was made from is complete all the same, so drift against it finds nothing.
func TestClickHouseChangedQueryKeepsTheRowsOfAViewE2E(t *testing.T) {
	for _, line := range storedViewLines {
		for _, test := range rowsOfAView {
			t.Run(line.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				url := viewWithRows(c, line.engine, test.storage, test.alter)

				inspected := runPtahIn(c, "schema", "inspect", "--db-url", url, "--format", "sql")
				described := filepath.Join(c.TempDir(), "described.sql")
				c.Assert(os.WriteFile(described, []byte(inspected.Stdout), 0o600), qt.IsNil)
				changed := filepath.Join(c.TempDir(), "changed.sql")
				c.Assert(os.WriteFile(changed, []byte(strings.Replace(inspected.Stdout, "SELECT k,", "SELECT k + 0 AS k,", 1)), 0o600), qt.IsNil)
				drift := runPtahIn(c, "schema", "drift", "--db-url", url, "--schema-file", described)
				applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", changed, "--auto-approve")

				c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
				c.Assert(inspected.Stdout, qt.Contains, test.inspected, historyComment(inspected))
				c.Assert(drift.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(drift))
				c.Assert(applied.ExitCode, qt.Equals, 2, historyComment(applied))
				c.Assert(applied.Stderr, qt.Contains, test.refusal, historyComment(applied))
				c.Assert(catalogReadBack(c, url, []string{"SELECT toString(k) FROM mv"}), qt.DeepEquals, [][]string{{"7"}})
			})
		}
	}
}

// viewWithRows is a scratch database on engine with a view mv stored with
// storage, which holds one row. SummingMergeTree deletes a row whose sums are
// all zero, so the row holds a number that is not. alter, where it is not empty, changes the table
// that holds it, whose name goes in place of %s.
func viewWithRows(c *qt.C, engine dbtarget.Engine, storage, alter string) string {
	c.Helper()
	url := createdDevDialectDatabase(c, dbtarget.URL(c, engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	statements := []string{
		"CREATE TABLE src (k UInt64, d DateTime, settings UInt8, ttl String) ENGINE = MergeTree ORDER BY k",
		"CREATE MATERIALIZED VIEW mv " + storage + " AS SELECT k, d, settings, ttl FROM src",
	}
	execEach(c, url, statements...)
	conn := connectDevDialect(c, url)
	rows := catalogReadBack(c, url, []string{"SELECT name FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '.inner')"})[0]
	c.Assert(rows, qt.HasLen, 1)
	_, err := conn.ExecContext(c.Context(), cmp.Or(strings.ReplaceAll(alter, "%s", "`"+rows[0]+"`"), "SELECT 1"))
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(c.Context(), "INSERT INTO src VALUES (7, now(), 2, '')")
	c.Assert(err, qt.IsNil)
	return url
}

// viewsWithColumns are views that state columns their query does not give, one
// with an engine of its own and one with the engine of a view created without
// a storage clause. merged reads what the view holds after two inserts of the
// key 1, dated 2030 and then 2031, and a merge. exit and answer are what an
// apply of a changed query ends with.
var viewsWithColumns = []struct {
	name, storage, query string
	inspected            string
	merged               string
	want                 [][]string
	exit                 int
	answer               string
}{
	{
		name:      "an aggregating engine",
		storage:   "(k UInt64, last SimpleAggregateFunction(max, DateTime)) ENGINE = AggregatingMergeTree ORDER BY k",
		query:     "SELECT k, max(d) AS last FROM src GROUP BY k",
		inspected: "CREATE MATERIALIZED VIEW `mv` (`k` UInt64, `last` SimpleAggregateFunction(max, DateTime)) ENGINE = AggregatingMergeTree ORDER BY k SETTINGS index_granularity = 8192 AS",
		merged:    "SELECT toString(toYear(last)) FROM mv",
		want:      [][]string{{"2031"}},
		exit:      2,
		answer:    "materialized view mv keeps its rows in a table of its own",
	},
	{
		name:      "the default engine",
		storage:   "(k UInt64, n Int32 CODEC(ZSTD(3))) ENGINE = MergeTree ORDER BY tuple()",
		query:     "SELECT k, count() AS n FROM src GROUP BY k",
		inspected: "CREATE MATERIALIZED VIEW `mv` (`k` UInt64, `n` Int32 CODEC(ZSTD(3))) ENGINE = MergeTree ORDER BY tuple() AS",
		merged:    "SELECT concat(toTypeName(n), ' ', toString(n)) FROM mv",
		want:      [][]string{{"Int32 1", "Int32 1"}},
		answer:    "Schema apply completed successfully.",
	},
}

// A view may state columns its query does not give, and under an aggregating
// engine their types decide which value a merge keeps. The description of the
// view carries the list, so a view created from it, by an apply or by a
// checkpoint, stores what the first one stores. Created with the types of the
// query instead, the aggregating view keeps the date of the first insert.
//
// A file that leaves the list out states other columns, which is reported. A
// changed query is refused for the view with an engine of its own, since the
// replacement would drop its rows. The other view is replaced, as every view
// with the default storage is, with the columns the file states.
func TestClickHouseViewKeepsColumnsOfItsOwnE2E(t *testing.T) {
	for _, line := range storedViewLines {
		for _, test := range viewsWithColumns {
			t.Run(line.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				database := func() string {
					return createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
				}
				source, copied := database(), database()
				history := []string{
					"CREATE TABLE src (k UInt64, d DateTime) ENGINE = MergeTree ORDER BY k",
					"CREATE MATERIALIZED VIEW mv " + test.storage + " AS " + test.query,
				}
				execEach(c, source, history...)
				file := func(name, text string) string {
					path := filepath.Join(c.TempDir(), name)
					c.Assert(os.WriteFile(path, []byte(text), 0o600), qt.IsNil)
					return path
				}

				inspected := runPtahIn(c, "schema", "inspect", "--db-url", source, "--format", "sql")
				described := file("described.sql", inspected.Stdout)
				authored := file("authored.sql", strings.Join(history, ";\n")+";\n")
				_, engine, _ := strings.Cut(test.storage, ") ENGINE")
				unlisted := file("unlisted.sql", history[0]+";\nCREATE MATERIALIZED VIEW mv ENGINE"+engine+" AS "+test.query+";\n")
				changed := file("changed.sql", strings.Replace(inspected.Stdout, "SELECT k,", "SELECT k + 0 AS k,", 1))
				drift := runPtahIn(c, "schema", "drift", "--db-url", source, "--schema-file", described)
				authoredDrift := runPtahIn(c, "schema", "drift", "--db-url", source, "--schema-file", authored)
				unlistedDrift := runPtahIn(c, "schema", "drift", "--db-url", source, "--schema-file", unlisted)
				replaced := runPtahIn(c, "schema", "apply", "--db-url", source, "--schema-file", changed, "--auto-approve")
				checkpoint := runPtahIn(c, "migrations", "checkpoint", "--shadow-db", database(),
					"--migrations-dir", writeStepDirectory(c, [][]string{history}), "--dry-run")
				applied := runPtahIn(c, "schema", "apply", "--db-url", copied, "--schema-file", described, "--auto-approve")
				execEach(c, copied, "INSERT INTO src VALUES (1, '2030-01-01 00:00:00')", "INSERT INTO src VALUES (1, '2031-01-01 00:00:00')", "OPTIMIZE TABLE mv FINAL")

				c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
				c.Assert(inspected.Stdout, qt.Contains, test.inspected, historyComment(inspected))
				c.Assert(drift.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(drift))
				c.Assert(authoredDrift.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(authoredDrift))
				c.Assert(unlistedDrift.ExitCode, qt.Equals, 1, historyComment(unlistedDrift))
				c.Assert(unlistedDrift.Stderr, qt.Contains, "which differs in the column list", historyComment(unlistedDrift))
				c.Assert(replaced.ExitCode, qt.Equals, test.exit, historyComment(replaced))
				c.Assert(replaced.Stdout+replaced.Stderr, qt.Contains, test.answer, historyComment(replaced))
				c.Assert(catalogReadBack(c, source, []string{viewColumnTypes}), qt.DeepEquals, catalogReadBack(c, copied, []string{viewColumnTypes}))
				c.Assert(checkpoint.ExitCode, qt.Equals, 0, historyComment(checkpoint))
				c.Assert(checkpoint.Stdout, qt.Contains, test.inspected, historyComment(checkpoint))
				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(catalogReadBack(c, copied, []string{test.merged}), qt.DeepEquals, test.want)
			})
		}
	}
}

// viewColumnTypes reads the types of the columns the view mv stores.
const viewColumnTypes = "SELECT concat(name, ' ', type) FROM system.columns WHERE database = currentDatabase() AND table = 'mv'"

// A file that states no column list declares the columns the query gives, and a
// view created from it has them, so the next comparison finds nothing. A scalar
// subquery is what tells the ways to ask the server for them apart: 24.10
// stores the type of one, and answers DESCRIBE of the query as a subquery with
// the same type under Nullable.
//
// After a change of the source table the query gives another type than the view
// stores, though nobody stated a list. The changed query still replaces the
// view, which takes the new type.
func TestClickHouseViewWithoutAColumnListTakesTheTypesOfItsQueryE2E(t *testing.T) {
	const table = "CREATE TABLE src (id UInt64, n Int32) ENGINE = MergeTree ORDER BY id;\n"
	const view = "CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY tuple() AS SELECT id, n, (SELECT max(id) FROM src) AS top FROM src;\n"
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			url := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			run := func(verb, text string, flags ...string) clirun.Result {
				file := filepath.Join(c.TempDir(), "schema.sql")
				c.Assert(os.WriteFile(file, []byte(text), 0o600), qt.IsNil)
				return runPtahIn(c, append([]string{"schema", verb, "--db-url", url, "--schema-file", file}, flags...)...)
			}
			widened := strings.Replace(table, "n Int32", "n Int64", 1)
			changed := widened + strings.Replace(view, "FROM src;", "FROM src WHERE id > 1;", 1)

			created := run("apply", table+view, "--auto-approve")
			same := run("drift", table+view)
			altered := run("apply", widened+view, "--auto-approve")
			stale := run("drift", widened+view)
			replaced := run("apply", changed, "--auto-approve")
			after := run("drift", changed)

			c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
			c.Assert(same.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(same))
			c.Assert(altered.ExitCode, qt.Equals, 0, historyComment(altered))
			c.Assert(stale.Stderr, qt.Contains, "the server gives other columns for the view's query than the database holds", historyComment(stale))
			c.Assert(replaced.ExitCode, qt.Equals, 0, historyComment(replaced))
			c.Assert(after.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(after))
			c.Assert(catalogReadBack(c, url, []string{viewColumnTypes})[0][1], qt.Equals, "n Int64")
		})
	}
}

// The server stores a column list in its own spelling, with the arguments of a
// codec filled in and the indexes after the columns. An author's spelling of
// the same list is applied once, and the next apply finds nothing to do.
func TestClickHouseViewColumnListInTheSpellingOfTheAuthorE2E(t *testing.T) {
	const source = "CREATE TABLE src (k UInt64, d DateTime) ENGINE = MergeTree ORDER BY k;\n" +
		"CREATE MATERIALIZED VIEW mv (INDEX i k TYPE minmax, k BIGINT UNSIGNED codec(Delta, ZSTD), d DateTime TTL d + INTERVAL 1 DAY,\n" +
		"  n Int32 default 1 NULL comment 'the author''s', s String DEFAULT CAST(k AS String), -- filled in\n" +
		"  b UInt8 MATERIALIZED CASE WHEN k > 1 THEN 1 ELSE 2 END, constraint c check k>=0 AND k<>5,\n) ENGINE = MergeTree ORDER BY k AS SELECT k, d FROM src;\n"
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			url := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			file := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(file, []byte(source), 0o600), qt.IsNil)

			applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--auto-approve")
			again := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
			c.Assert(again.Stderr, qt.Not(qt.Contains), "view-storage", historyComment(again))
			c.Assert(catalogReadBack(c, url, []string{viewColumnTypes}), qt.DeepEquals,
				[][]string{{"b UInt8", "d DateTime", "k UInt64", "n Nullable(Int32)", "s String"}})
		})
	}
}

// The server does not say which columns a query gives when a table the query
// reads is gone. The description then carries the list the server stores, for
// either storage, so it creates the view with the types it has.
func TestClickHouseViewIsDescribedWithoutItsSourceE2E(t *testing.T) {
	for _, line := range storedViewLines {
		for _, test := range viewsWithColumns {
			t.Run(line.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				url := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
				execEach(c, url, "CREATE TABLE src (k UInt64, d DateTime) ENGINE = MergeTree ORDER BY k",
					"CREATE MATERIALIZED VIEW mv "+test.storage+" AS "+test.query, "RENAME TABLE src TO moved")

				inspected := runPtahIn(c, "schema", "inspect", "--db-url", url, "--format", "sql")

				c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
				c.Assert(inspected.Stdout, qt.Contains, test.inspected, historyComment(inspected))
			})
		}
	}
}

// ALTER TABLE on the table that holds a view's rows changes what the view
// stores and leaves the view's own statement as it was. The description states
// the columns of the table, so it creates the view with them. A file that
// states no storage for a view with the default one makes no claim about them.
func TestClickHouseViewIsDescribedWithTheColumnsOfItsAlteredTableE2E(t *testing.T) {
	const silent = "CREATE TABLE src (k UInt64, d DateTime, settings UInt8, ttl String) ENGINE = MergeTree ORDER BY k;\n" +
		"CREATE MATERIALIZED VIEW mv AS SELECT k, d, settings, ttl FROM src;\n"
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			url := viewWithRows(c, line.engine, "ENGINE = MergeTree ORDER BY tuple()", "ALTER TABLE %s ADD COLUMN extra Int32 DEFAULT 5, ADD INDEX i k TYPE minmax")
			copied := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			described, unstated := filepath.Join(c.TempDir(), "described.sql"), filepath.Join(c.TempDir(), "silent.sql")
			c.Assert(os.WriteFile(unstated, []byte(silent), 0o600), qt.IsNil)

			inspected := runPtahIn(c, "schema", "inspect", "--db-url", url, "--format", "sql")
			c.Assert(os.WriteFile(described, []byte(inspected.Stdout), 0o600), qt.IsNil)
			drift := runPtahIn(c, "schema", "drift", "--db-url", url, "--schema-file", described)
			noClaim := runPtahIn(c, "schema", "drift", "--db-url", url, "--schema-file", unstated)
			created := runPtahIn(c, "schema", "apply", "--db-url", copied, "--schema-file", described, "--auto-approve")
			compared := runPtahIn(c, "schema", "drift", "--db-url", copied, "--schema-file", described)

			c.Assert(inspected.Stdout, qt.Contains, "`extra` Int32 DEFAULT 5, INDEX i k TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple() AS", historyComment(inspected))
			c.Assert(drift.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(drift))
			c.Assert(noClaim.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(noClaim))
			c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
			c.Assert(compared.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(compared))
		})
	}
}

// The server tells an account which columns a query gives only where the
// account may read the tables of the query. A plan saved by an account that may
// not is applied by one that may: the views did not change between them. The
// first account may read the catalog, as what else it is refused there is part
// of the plan's fingerprint.
func TestClickHouseSavedPlanIsAppliedByAnotherAccountE2E(t *testing.T) {
	const source = "CREATE TABLE src (k UInt64, d DateTime) ENGINE = MergeTree ORDER BY k;\n" +
		"CREATE MATERIALIZED VIEW mv AS SELECT k, d FROM src;\n" +
		"CREATE MATERIALIZED VIEW keyed ENGINE = MergeTree ORDER BY k AS SELECT k, d FROM src;\n" +
		"CREATE MATERIALIZED VIEW typed (k UInt64, last SimpleAggregateFunction(max, DateTime)) ENGINE = AggregatingMergeTree ORDER BY k AS SELECT k, max(d) AS last FROM src GROUP BY k;\n"
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			url := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			conn := connectDevDialect(c, url)
			limited := limitedUser(c, url, conn, "SHOW TABLES, SHOW COLUMNS ON "+conn.Info().Schema+".*", "SELECT ON system.*", "SHOW ACCESS ON *.*")
			before, after, plan := filepath.Join(c.TempDir(), "before.sql"), filepath.Join(c.TempDir(), "after.sql"), filepath.Join(c.TempDir(), "plan.json")
			c.Assert(os.WriteFile(before, []byte(source), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(after, []byte(source+"CREATE TABLE added (id UInt64) ENGINE = MergeTree ORDER BY id;\n"), 0o600), qt.IsNil)

			created := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", before, "--auto-approve")
			planned := runPtahIn(c, "schema", "plan", "--db-url", limited, "--schema-file", after, "--save", "--output", plan)
			applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--plan", plan, "--auto-approve")

			c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(catalogReadBack(c, url, []string{"SELECT name FROM system.tables WHERE database = currentDatabase() AND name = 'added'"}), qt.DeepEquals, [][]string{{"added"}})
		})
	}
}

// 24.10 refuses a statement whose subquery selects another analyzer than the
// statement does, so the server says which columns such a query gives only when
// it is asked with the same setting. 26.12 has no other analyzer, and stores
// the setting as true whatever the query says.
func TestClickHouseViewWhoseQuerySelectsTheAnalyzerE2E(t *testing.T) {
	c := qt.New(t)
	const source = "CREATE TABLE src (k UInt64) ENGINE = MergeTree ORDER BY k;\n" +
		"CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY tuple() AS SELECT k FROM src SETTINGS allow_experimental_analyzer = 0;\n"
	url := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse2410), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte(source), 0o600), qt.IsNil)

	applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--auto-approve")
	drift := runPtahIn(c, "schema", "drift", "--db-url", url, "--schema-file", file)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(drift.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(drift))
}
