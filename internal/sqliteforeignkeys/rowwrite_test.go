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
		{statement: `delete from "main"."T"`, want: sqliteforeignkeys.RowWrite{Schema: "main", Table: "T", Deletes: true}},
		{statement: "/* c */ DELETE FROM [a b]", want: sqliteforeignkeys.RowWrite{Table: "a b", Deletes: true}},
		{statement: "\ufeffDELETE FROM\ufeff t", want: sqliteforeignkeys.RowWrite{Table: "t", Deletes: true}},
		{statement: `DELETE FROM "a""b"`, want: sqliteforeignkeys.RowWrite{Table: `a"b`, Deletes: true}},
		{statement: `REPLACE INTO t VALUES (1)`, want: sqliteforeignkeys.RowWrite{Table: "t", Inserts: true, Replaces: true}},
		{
			statement: `INSERT OR REPLACE INTO temp.t VALUES (1)`,
			want:      sqliteforeignkeys.RowWrite{Schema: "temp", Table: "t", Inserts: true, Replaces: true},
		},
		{statement: `INSERT OR IGNORE INTO t VALUES (1)`, want: sqliteforeignkeys.RowWrite{Table: "t", Inserts: true}},
		{statement: `INSERT INTO t SELECT * FROM u`, want: sqliteforeignkeys.RowWrite{Table: "t", Inserts: true}},
		{statement: `INSERT INTO t (id) VALUES (1) ON CONFLICT DO NOTHING`, want: sqliteforeignkeys.RowWrite{Table: "t", Inserts: true}},
		{
			statement: `INSERT INTO t (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET id = 9 WHERE id = 1 ON CONFLICT (a, b) DO UPDATE SET b = 2`,
			want:      sqliteforeignkeys.RowWrite{Table: "t", Inserts: true, Sets: []string{"id", "b"}},
		},
		{
			statement: `UPDATE t SET "id" = id + 1, a = (SELECT b, d = 2 FROM u WHERE c = 1), ("x y", [z]) = (1, 2) WHERE x = 1`,
			want:      sqliteforeignkeys.RowWrite{Table: "t", Sets: []string{"id", "a", "x y", "z"}},
		},
		{
			statement: `UPDATE t SET a = b IS NOT DISTINCT FROM c, d = 1 FROM u, (SELECT 1) AS v WHERE x = 1`,
			want:      sqliteforeignkeys.RowWrite{Table: "t", Sets: []string{"a", "d"}},
		},
		{statement: `UPDATE OR REPLACE t SET a = 1`, want: sqliteforeignkeys.RowWrite{Table: "t", Replaces: true, Sets: []string{"a"}}},
		{
			statement: `UPDATE main.t AS p SET a = 1 FROM u`,
			want:      sqliteforeignkeys.RowWrite{Schema: "main", Table: "t", Sets: []string{"a"}},
		},
		{
			statement: `WITH d (id) AS (SELECT id FROM u) DELETE FROM t WHERE id IN (SELECT id FROM d)`,
			want:      sqliteforeignkeys.RowWrite{Table: "t", Deletes: true},
		},
		{
			statement: `WITH replace AS (SELECT 1), "delete" (x) AS NOT MATERIALIZED (SELECT 2) UPDATE t SET a = 1`,
			want:      sqliteforeignkeys.RowWrite{Table: "t", Sets: []string{"a"}},
		},
		{
			statement: `WITH d AS (SELECT 1) REPLACE INTO t SELECT * FROM d`,
			want:      sqliteforeignkeys.RowWrite{Table: "t", Inserts: true, Replaces: true},
		},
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

func TestReadTrigger(t *testing.T) {
	replaced := []sqliteforeignkeys.RowWrite{{Table: "p", Inserts: true, Replaces: true}}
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
			want: []sqliteforeignkeys.RowWrite{
				{Table: "log", Inserts: true}, {Table: "p", Replaces: true, Sets: []string{"id"}}, {Table: "q", Deletes: true},
			},
		},
		{
			name:       "names that are the word begin",
			definition: `CREATE TRIGGER begin AFTER UPDATE OF begin ON begin BEGIN REPLACE INTO p VALUES (1); END`,
			want:       replaced,
		},
		{
			name:       "a condition on a column with the name begin",
			definition: `CREATE TRIGGER t AFTER UPDATE ON source WHEN NEW.begin > OLD.begin BEGIN REPLACE INTO p VALUES (1); END`,
			want:       replaced,
		},
		{name: "no trigger", definition: `CREATE TABLE t (id INT)`},
		{name: "no body", definition: `CREATE TRIGGER t AFTER DELETE ON source`},
		{name: "a condition and no body", definition: `CREATE TRIGGER t AFTER DELETE ON source WHEN OLD.begin`},
		{name: "no table", definition: `CREATE TRIGGER t AFTER DELETE ON`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqliteforeignkeys.ReadTrigger(test.definition).Writes, qt.DeepEquals, test.want)
		})
	}
}

func TestTriggerFiredBy(t *testing.T) {
	events := []string{`DELETE`, `INSERT`, `UPDATE`, `UPDATE OF "insert"`}
	tests := []struct {
		statement string
		want      []bool
	}{
		{statement: `DELETE FROM t`, want: []bool{true, false, false, false}},
		{statement: `INSERT INTO t VALUES (1)`, want: []bool{false, true, false, false}},
		{statement: `UPDATE t SET a = 1`, want: []bool{false, false, true, true}},
		{statement: `INSERT INTO t VALUES (1) ON CONFLICT DO UPDATE SET a = 1`, want: []bool{false, true, true, true}},
		{statement: `REPLACE INTO t VALUES (1)`, want: []bool{true, true, false, false}},
		{statement: `UPDATE OR REPLACE t SET a = 1`, want: []bool{true, false, true, true}},
	}
	for _, test := range tests {
		t.Run(test.statement, func(t *testing.T) {
			c := qt.New(t)
			write, ok := sqliteforeignkeys.ReadRowWrite(test.statement)
			c.Assert(ok, qt.IsTrue)

			got := make([]bool, len(events))
			for index, event := range events {
				got[index] = sqliteforeignkeys.ReadTrigger(`CREATE TRIGGER x AFTER ` + event + ` ON t BEGIN SELECT 1; END`).FiredBy(write)
			}

			c.Assert(got, qt.DeepEquals, test.want)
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
	tests := []struct{ statement, schema, table string }{
		{statement: `ALTER TABLE t RENAME TO u`, table: "t"},
		{statement: `alter table main."a""b" rename to "c"`, schema: "main", table: `a"b`},
	}
	for _, test := range tests {
		t.Run(test.statement, func(t *testing.T) {
			c := qt.New(t)

			schema, table, ok := sqliteforeignkeys.ReadTableRename(test.statement)

			c.Assert(ok, qt.IsTrue)
			c.Assert(schema, qt.Equals, test.schema)
			c.Assert(table, qt.Equals, test.table)
		})
	}
}

func TestReadTableRename_FailurePath(t *testing.T) {
	for _, statement := range []string{
		``, `ALTER TABLE`, `ALTER TABLE t`, `ALTER TABLE t RENAME a TO b`, `ALTER TABLE t RENAME COLUMN a TO b`, `ALTER TABLE t ADD COLUMN a`,
	} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)

			schema, table, ok := sqliteforeignkeys.ReadTableRename(statement)

			c.Assert(ok, qt.IsFalse)
			c.Assert(schema+table, qt.Equals, "")
		})
	}
}

func TestReadDropTable_HappyPath(t *testing.T) {
	tests := []struct{ statement, schema, table string }{
		{statement: `DROP TABLE t`, table: "t"},
		{statement: "drop /* c */ table `a``b`", table: "a`b"},
		{statement: `DROP TABLE IF EXISTS main."t"`, schema: "main", table: "t"},
		{statement: `DROP TABLE "if"`, table: "if"},
	}
	for _, test := range tests {
		t.Run(test.statement, func(t *testing.T) {
			c := qt.New(t)

			schema, table, ok := sqliteforeignkeys.ReadDropTable(test.statement)

			c.Assert(ok, qt.IsTrue)
			c.Assert(schema, qt.Equals, test.schema)
			c.Assert(table, qt.Equals, test.table)
		})
	}
}

func TestReadDropTable_FailurePath(t *testing.T) {
	for _, statement := range []string{``, `DROP TABLE`, `DROP INDEX t`, `DROP VIEW t`, `DELETE FROM t`} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)

			schema, table, ok := sqliteforeignkeys.ReadDropTable(statement)

			c.Assert(ok, qt.IsFalse)
			c.Assert(schema+table, qt.Equals, "")
		})
	}
}
