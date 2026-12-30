//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestSQLiteSchemaHandoversE2E(t *testing.T) {
	const base = "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT);"
	const both = base + "CREATE TABLE u(id INTEGER PRIMARY KEY, a TEXT);"
	const converted = base + "CREATE TABLE u(id INTEGER PRIMARY KEY, a TEXT NOT NULL DEFAULT 'z');"
	const view = base + "CREATE VIEW u AS SELECT id FROM t;"
	const trigger = "CREATE TRIGGER g AFTER INSERT ON "
	const action = " BEGIN SELECT 1; END;"
	for _, tc := range []struct{ name, initial, desired string }{
		{"index", both + "CREATE INDEX ix ON t(a);", converted + "CREATE INDEX ix ON u(a);"},
		{"trigger", both + trigger + "t" + action, converted + trigger + "u" + action},
		{"index swap", both + "CREATE INDEX ix ON t(a); CREATE INDEX iy ON u(a);",
			"CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER);CREATE TABLE u(id INTEGER PRIMARY KEY, a INTEGER);CREATE INDEX ix ON u(a); CREATE INDEX iy ON t(a);"},
		{"trigger swap", both + trigger + "t" + action + "CREATE TRIGGER h AFTER INSERT ON u" + action,
			"CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER);CREATE TABLE u(id INTEGER PRIMARY KEY, a INTEGER);" + trigger + "u" + action + "CREATE TRIGGER h AFTER INSERT ON t" + action},
		{"view to table", view, both},
		{"table to view", both + trigger + "u" + action, view},
		{"output alias", "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT,b TEXT);CREATE VIEW v AS SELECT id,b FROM t;", base + "CREATE VIEW v AS SELECT id,a AS b FROM t;"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			_, url := sqliteCollationDatabase(c, c.TempDir(), tc.initial)
			after := writeTriggerNamespaceSchema(c, tc.desired)
			applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", after, "--auto-approve")
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			again := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", after, "--dry-run")
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
		})
	}
}

func TestSQLiteScratchNamesE2E(t *testing.T) {
	for _, tc := range []struct {
		name, initial, desired string
		args                   []string
	}{
		{"view", "CREATE VIEW new_t AS SELECT 1 AS one;", "CREATE VIEW new_t AS SELECT 1 AS one;", nil},
		{"index", "CREATE INDEX new_t ON t(id);", "CREATE INDEX new_t ON t(id);", nil},
		{"mixed case", "CREATE TABLE NEW_T(k INT);", "CREATE TABLE NEW_T(k INT);", nil},
		{"removed", "CREATE TABLE NEW_T(k INT);", "", nil},
		{"excluded", "CREATE TABLE new_t(k INT);", "", []string{"--exclude", "new_t"}},
		{"excluded index owner", "CREATE TABLE hidden(k INT);CREATE INDEX new_t ON hidden(k);", "", []string{"--exclude", "hidden"}},
		{"excluded view", "CREATE VIEW new_t AS SELECT 1 AS one;", "", []string{"--exclude", "new_t"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			db, url := sqliteCollationDatabase(c, c.TempDir(), "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT); INSERT INTO t VALUES(1,'2');"+tc.initial)
			after := writeTriggerNamespaceSchema(c, "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER);"+tc.desired)
			args := []string{"schema", "apply", "--db-url", url, "--schema-file", after, "--auto-approve"}
			applied := runPtahIn(c, append(args, tc.args...)...)
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(readSQLiteCount(c, db, "SELECT count(*) FROM t WHERE a=2 AND typeof(a)='integer'"), qt.Equals, 1)
		})
	}
}

func TestSQLiteReadbackDeclarationsE2E(t *testing.T) {
	for _, ddl := range []string{
		"CREATE TABLE users (id INTEGER PRIMARY KEY,email TEXT\n UNIQUE,org TEXT,handle TEXT,CONSTRAINT uq_users_org_handle UNIQUE (org,handle));",
		"CREATE TABLE t(a INT UNIQUE,b INT CONSTRAINT uq_b\nUNIQUE);",
		"CREATE TABLE t(a INT,b INT,UNIQUE(a),CONSTRAINT u2 UNIQUE(b));",
		`CREATE TABLE t("a,b" INT,a INT,b INT,CONSTRAINT pair_uq UNIQUE(a,b),CONSTRAINT comma_uq UNIQUE("a,b"));`,
		"CREATE VIRTUAL TABLE docs USING \"fts5\"(\n title,\n body\n);",
		"CREATE VIRTUAL TABLE docs USING [fts5]( title, body );",
		"CREATE VIRTUAL TABLE docs USING `fts5`(title, body);",
	} {
		t.Run(ddl, func(t *testing.T) {
			c := qt.New(t)
			_, url := sqliteCollationDatabase(c, c.TempDir(), ddl)
			result := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", writeTriggerNamespaceSchema(c, ddl), "--dry-run")
			c.Assert(result.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(result))
		})
	}
}

func TestSQLitePriorOrphanE2E(t *testing.T) {
	c := qt.New(t)
	const fk = "CREATE TABLE p(id INTEGER PRIMARY KEY);CREATE TABLE c(id INTEGER PRIMARY KEY,p_id INT REFERENCES p(id));"
	db, url := sqliteCollationDatabase(c, c.TempDir(), "PRAGMA foreign_keys=OFF;"+fk+"INSERT INTO c VALUES(1,99);CREATE TABLE t(a TEXT);")
	after := writeTriggerNamespaceSchema(c, fk+"CREATE TABLE t(a INTEGER);")
	applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", after, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(readSQLiteCount(c, db, "SELECT count(*) FROM pragma_foreign_key_check"), qt.Equals, 1)
	c.Assert(applied.Stderr, qt.Contains, "1 row(s) of c", historyComment(applied))
}
