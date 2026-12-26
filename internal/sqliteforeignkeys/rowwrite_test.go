package sqliteforeignkeys_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqliteforeignkeys"
)

func TestReadRowWrite_HappyPath(t *testing.T) {
	tests := []struct {
		statement string
		want      sqliteforeignkeys.RowWrite
	}{
		{statement: `DELETE FROM t WHERE id = 1`, want: sqliteforeignkeys.RowWrite{Table: "t", Deletes: true}},
		{statement: `delete from "main"."T"`, want: sqliteforeignkeys.RowWrite{Table: "T", Deletes: true}},
		{statement: "/* c */ DELETE FROM [a b]", want: sqliteforeignkeys.RowWrite{Table: "a b", Deletes: true}},
		{statement: `DELETE FROM "a""b"`, want: sqliteforeignkeys.RowWrite{Table: `a"b`, Deletes: true}},
		{statement: `REPLACE INTO t VALUES (1)`, want: sqliteforeignkeys.RowWrite{Table: "t", Replaces: true}},
		{statement: `INSERT OR REPLACE INTO main.t VALUES (1)`, want: sqliteforeignkeys.RowWrite{Table: "t", Replaces: true}},
		{statement: `INSERT OR IGNORE INTO t VALUES (1)`, want: sqliteforeignkeys.RowWrite{Table: "t", Adds: true}},
		{statement: `INSERT INTO t SELECT * FROM u`, want: sqliteforeignkeys.RowWrite{Table: "t", Adds: true}},
		{statement: `INSERT INTO t (id) VALUES (1) ON CONFLICT DO NOTHING`, want: sqliteforeignkeys.RowWrite{Table: "t", Adds: true}},
		{
			statement: `INSERT INTO t (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET id = 9 WHERE id = 1`,
			want:      sqliteforeignkeys.RowWrite{Table: "t"},
		},
		{statement: `UPDATE t SET "id" = id + 1, a = (SELECT b FROM u WHERE c = 1) WHERE x = 1`, want: sqliteforeignkeys.RowWrite{Table: "t"}},
		{statement: `UPDATE OR REPLACE t SET a = 1`, want: sqliteforeignkeys.RowWrite{Table: "t", Replaces: true}},
		{statement: `UPDATE main.t AS p SET a = 1 FROM u`, want: sqliteforeignkeys.RowWrite{Table: "t"}},
		{
			statement: `WITH d (id) AS (SELECT id FROM u) DELETE FROM t WHERE id IN (SELECT id FROM d)`,
			want:      sqliteforeignkeys.RowWrite{Table: "t", Deletes: true},
		},
		{
			statement: `WITH replace AS (SELECT 1), "delete" (x) AS NOT MATERIALIZED (SELECT 2) UPDATE t SET a = 1`,
			want:      sqliteforeignkeys.RowWrite{Table: "t"},
		},
		{statement: `WITH d AS (SELECT 1) REPLACE INTO t SELECT * FROM d`, want: sqliteforeignkeys.RowWrite{Table: "t", Replaces: true}},
	}
	for _, test := range tests {
		t.Run(test.statement, func(t *testing.T) {
			c := qt.New(t)

			got, ok := sqliteforeignkeys.ReadRowWrite(test.statement)

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

func TestReadRowWrite_FailurePath(t *testing.T) {
	for _, statement := range []string{
		``, `-- DELETE FROM t`, `SELECT * FROM t`, `WITH d AS (SELECT 1) SELECT * FROM d`, `WITH d AS (DELETE`,
		`CREATE TABLE t (id INT)`, `DROP TABLE t`, `DELETE`, `INSERT OR REPLACE`, `PRAGMA foreign_keys = off`,
	} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)

			got, ok := sqliteforeignkeys.ReadRowWrite(statement)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.DeepEquals, sqliteforeignkeys.RowWrite{})
		})
	}
}

func TestReadTriggerWrites(t *testing.T) {
	tests := []struct {
		name, definition string
		want             []sqliteforeignkeys.RowWrite
	}{
		{
			name: "every statement of the body",
			definition: `CREATE TRIGGER t AFTER UPDATE OF a, b ON source WHEN NEW.a > 1 BEGIN
				SELECT CASE WHEN NEW.a THEN RAISE(ABORT, 'no; never') END;
				INSERT INTO log SELECT * FROM p;
				UPDATE OR REPLACE p SET id = CASE id WHEN 1 THEN 2 END;
				DELETE FROM q;
			END`,
			want: []sqliteforeignkeys.RowWrite{{Table: "log", Adds: true}, {Table: "p", Replaces: true}, {Table: "q", Deletes: true}},
		},
		{
			name:       "names that are the word begin",
			definition: `CREATE TRIGGER begin AFTER UPDATE OF begin ON begin BEGIN REPLACE INTO p VALUES (1); END`,
			want:       []sqliteforeignkeys.RowWrite{{Table: "p", Replaces: true}},
		},
		{name: "no trigger", definition: `CREATE TABLE t (id INT)`},
		{name: "no body", definition: `CREATE TRIGGER t AFTER DELETE ON source`},
		{name: "no table", definition: `CREATE TRIGGER t AFTER DELETE ON`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqliteforeignkeys.ReadTriggerWrites(test.definition), qt.DeepEquals, test.want)
		})
	}
}

func TestReplacesRows(t *testing.T) {
	tests := []struct {
		definition string
		want       bool
	}{
		{definition: `CREATE TABLE t (id INTEGER PRIMARY KEY ON CONFLICT REPLACE)`, want: true},
		{definition: `CREATE TABLE t (a TEXT, UNIQUE (a) on /* c */ conflict replace)`, want: true},
		{definition: `CREATE TABLE t (a TEXT NOT NULL ON CONFLICT REPLACE DEFAULT '' UNIQUE ON CONFLICT REPLACE)`, want: true},
		{definition: `CREATE TABLE t (a TEXT NOT NULL ON CONFLICT REPLACE DEFAULT 'x' UNIQUE)`},
		{definition: `CREATE TABLE t (a TEXT UNIQUE ON CONFLICT IGNORE, replaced TEXT CHECK (replace(a, 'x', '') <> 'ON CONFLICT REPLACE'))`},
	}
	for _, test := range tests {
		t.Run(test.definition, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqliteforeignkeys.ReplacesRows(test.definition), qt.Equals, test.want)
		})
	}
}

func TestReadTableRename_HappyPath(t *testing.T) {
	tests := []struct{ statement, want string }{
		{statement: `ALTER TABLE t RENAME TO u`, want: "t"},
		{statement: `alter table main."a""b" rename to "c"`, want: `a"b`},
	}
	for _, test := range tests {
		t.Run(test.statement, func(t *testing.T) {
			c := qt.New(t)

			got, ok := sqliteforeignkeys.ReadTableRename(test.statement)

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestReadTableRename_FailurePath(t *testing.T) {
	for _, statement := range []string{
		``, `ALTER TABLE`, `ALTER TABLE t`, `ALTER TABLE t RENAME a TO b`, `ALTER TABLE t RENAME COLUMN a TO b`, `ALTER TABLE t ADD COLUMN a`,
	} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)

			got, ok := sqliteforeignkeys.ReadTableRename(statement)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}

func TestReadDropTable_HappyPath(t *testing.T) {
	tests := []struct{ statement, want string }{
		{statement: `DROP TABLE t`, want: "t"},
		{statement: "drop /* c */ table `a``b`", want: "a`b"},
		{statement: `DROP TABLE IF EXISTS main."t"`, want: "t"},
		{statement: `DROP TABLE "if"`, want: "if"},
	}
	for _, test := range tests {
		t.Run(test.statement, func(t *testing.T) {
			c := qt.New(t)

			got, ok := sqliteforeignkeys.ReadDropTable(test.statement)

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestReadDropTable_FailurePath(t *testing.T) {
	for _, statement := range []string{``, `DROP TABLE`, `DROP INDEX t`, `DROP VIEW t`, `DELETE FROM t`} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)

			got, ok := sqliteforeignkeys.ReadDropTable(statement)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}
