//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// bodyEditDatabases creates an empty scratch database on each engine and
// returns its URL.
var bodyEditDatabases = map[string]func(c *qt.C) string{
	"sqlite":    sqliteScratchURL,
	"mysql":     autoIncrementDatabases["mysql"],
	"mariadb":   autoIncrementDatabases["mariadb"],
	"sqlserver": autoIncrementDatabases["sqlserver"],
	"postgres": func(c *qt.C) string {
		return createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), "DROP DATABASE IF EXISTS %s WITH (FORCE)", renameInPath)
	},
	"cockroachdb": func(c *qt.C) string {
		return createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.CockroachDB), "DROP DATABASE IF EXISTS %s CASCADE", renameInPath)
	},
	"clickhouse": func(c *qt.C) string {
		return createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	},
	"clickhouse 24.10": func(c *qt.C) string {
		return createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse2410), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	},
}

// A server keeps a view or a trigger in its own spelling, or as the statement
// that made it, comments and all. Each edit here changes what the object does by
// parentheses, by a comment or by an alias alone, so the plan replaces it. The
// text of each side settles: applied, it plans nothing.
func TestViewAndTriggerBodyEditsAreAppliedE2E(t *testing.T) {
	const table = "CREATE TABLE t (id int NOT NULL PRIMARY KEY, a int, b int, s varchar(20));\n"
	const clickHouseTable = "CREATE TABLE t (id Int32, a Int32, b Int32, s String) ENGINE = MergeTree ORDER BY id;\n"
	const rows = "INSERT INTO t (id, a, b, s) VALUES (1, 1, 10, 'x'), (2, 0, 20, 'x'), (3, 1, 30, 'x')"
	tests := []struct {
		name, engine, table string
		from, to            string
		// read is what the edited object does.
		read string
		want []string
	}{
		{
			name: "a comparison grouped beside a product", engine: "sqlite", table: table,
			from: "CREATE VIEW v AS SELECT sum(a = 1 * b) AS x FROM t;",
			to:   "CREATE VIEW v AS SELECT sum((a = 1) * b) AS x FROM t;",
			read: "SELECT x FROM v", want: []string{"40"},
		},
		{
			name: "a comparison grouped beside a product", engine: "mysql", table: table,
			from: "CREATE VIEW v AS SELECT sum(a = 1 * b) AS x FROM t;",
			to:   "CREATE VIEW v AS SELECT sum((a = 1) * b) AS x FROM t;",
			read: "SELECT x FROM v", want: []string{"40"},
		},
		{
			name: "a comparison grouped beside a product", engine: "mariadb", table: table,
			from: "CREATE VIEW v AS SELECT sum((a = 1) * b) AS x FROM t;",
			to:   "CREATE VIEW v AS SELECT sum(a = 1 * b) AS x FROM t;",
			read: "SELECT x FROM v", want: []string{"0"},
		},
		{
			name: "a comparison grouped beside a product", engine: "clickhouse", table: clickHouseTable,
			from: "CREATE VIEW v AS SELECT sum(a = 1 * b) AS x FROM t;",
			to:   "CREATE VIEW v AS SELECT sum((a = 1) * b) AS x FROM t;",
			read: "SELECT toString(x) FROM v", want: []string{"40"},
		},
		{
			name: "a comparison grouped beside a product", engine: "clickhouse 24.10", table: clickHouseTable,
			from: "CREATE VIEW v AS SELECT sum((a = 1) * b) AS x FROM t;",
			to:   "CREATE VIEW v AS SELECT sum(a = 1 * b) AS x FROM t;",
			read: "SELECT toString(x) FROM v", want: []string{"0"},
		},
		{
			name: "a comparison under a cast", engine: "postgres", table: table,
			from: "CREATE VIEW v AS SELECT id, a = 1::integer AS x FROM t;",
			to:   "CREATE VIEW v AS SELECT id, (a = 1)::integer AS x FROM t;",
			read: "SELECT x::text FROM v", want: []string{"0", "1", "1"},
		},
		{
			name: "a condition after a comment", engine: "mysql", table: table,
			from: "CREATE VIEW v AS SELECT id FROM t WHERE a = 1 -- don't add: AND b = 10\n;",
			to:   "CREATE VIEW v AS SELECT id FROM t WHERE a = 1 -- don't add:\n AND b = 10;",
			read: "SELECT id FROM v", want: []string{"1"},
		},
		{
			name: "a condition after a comment", engine: "clickhouse", table: clickHouseTable,
			from: "CREATE VIEW v AS SELECT id FROM t WHERE a = 1 -- don't add: AND b = 10\n;",
			to:   "CREATE VIEW v AS SELECT id FROM t WHERE a = 1 -- don't add:\n AND b = 10;",
			read: "SELECT toString(id) FROM v", want: []string{"1"},
		},
		{
			name: "a string after a comment", engine: "sqlserver", table: table,
			from: "GO\nCREATE VIEW v AS SELECT /* don't touch */ 'Active' AS st FROM t WHERE id = 1;\nGO\n",
			to:   "GO\nCREATE VIEW v AS SELECT /* don't touch */ 'ACTIVE' AS st FROM t WHERE id = 1;\nGO\n",
			read: "SELECT st FROM v", want: []string{"ACTIVE"},
		},
		{
			name: "an aggregate that gains an alias", engine: "sqlite", table: table,
			from: "CREATE VIEW v AS SELECT count(id) FROM t;",
			to:   "CREATE VIEW v AS SELECT count(id) AS count FROM t;",
			read: "SELECT count FROM v", want: []string{"3"},
		},
		{
			name: "an aggregate that loses its alias", engine: "mysql", table: table,
			from: "CREATE VIEW v AS SELECT count(id) AS count FROM t;",
			to:   "CREATE VIEW v AS SELECT count(id) FROM t;",
			read: "SELECT `count(id)` FROM v", want: []string{"3"},
		},
		{
			name: "an operation that loses its alias", engine: "mariadb", table: table,
			from: "CREATE VIEW v AS SELECT id, a - b AS b FROM t;",
			to:   "CREATE VIEW v AS SELECT id, a - b FROM t;",
			read: "SELECT `a - b` FROM v", want: []string{"-20", "-29", "-9"},
		},
		{
			name: "an operation that loses its alias", engine: "postgres", table: table,
			from: "CREATE VIEW v AS SELECT id, a - b AS b FROM t;",
			to:   "CREATE VIEW v AS SELECT id, a - b FROM t;",
			read: `SELECT "?column?"::text FROM v`, want: []string{"-20", "-29", "-9"},
		},
		{
			name: "an operation that loses its alias", engine: "cockroachdb", table: table,
			from: "CREATE VIEW v AS SELECT id, a - b AS b FROM t;",
			to:   "CREATE VIEW v AS SELECT id, a - b FROM t;",
			read: `SELECT "?column?"::text FROM v`, want: []string{"-20", "-29", "-9"},
		},
		{
			name: "a trigger with an apostrophe in a comment", engine: "sqlite", table: table,
			from: "CREATE TRIGGER tr AFTER INSERT ON t BEGIN\n -- don't touch\n UPDATE t SET s = 'Active' WHERE id = NEW.id;\nEND;",
			to:   "CREATE TRIGGER tr AFTER INSERT ON t BEGIN\n -- don't touch\n UPDATE t SET s = 'ACTIVE' WHERE id = NEW.id;\nEND;",
			read: "SELECT instr(sql, 'ACTIVE') > 0 FROM sqlite_master WHERE name = 'tr'",
			want: []string{"1"},
		},
		{
			name: "a trigger with a comparison beside a sum", engine: "mysql", table: table,
			from: "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1 + NEW.a = NEW.b;",
			to:   "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1 + (NEW.a = NEW.b);",
			read: "SELECT ACTION_STATEMENT FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = DATABASE()",
			want: []string{"SET NEW.a = 1 + (NEW.a = NEW.b)"},
		},
	}
	for _, test := range tests {
		t.Run(test.engine+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)
			url := bodyEditDatabases[test.engine](c)
			apply := func(objects string) string {
				result := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", writtenSchema(c, test.table+objects), "--auto-approve")
				c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
				return result.Stdout
			}
			apply(test.from)
			_, err := connectDevDialect(c, url).ExecContext(c.Context(), rows)
			c.Assert(err, qt.IsNil)
			c.Assert(apply(test.from), qt.Equals, "Schema is synced, no changes to be made.\n")

			applied := apply(test.to)

			c.Assert(applied, qt.Not(qt.Equals), "Schema is synced, no changes to be made.\n")
			c.Assert(catalogReadBack(c, url, []string{test.read}), qt.DeepEquals, [][]string{test.want})
			c.Assert(apply(test.to), qt.Equals, "Schema is synced, no changes to be made.\n")
		})
	}
}
