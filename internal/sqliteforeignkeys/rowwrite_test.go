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
		{statement: `DELETE FROM t WHERE id = 1`, want: sqliteforeignkeys.RowWrite{Table: "t"}},
		{statement: `delete from "main"."T"`, want: sqliteforeignkeys.RowWrite{Table: "T"}},
		{statement: "/* c */ DELETE FROM [a b]", want: sqliteforeignkeys.RowWrite{Table: "a b"}},
		{statement: `DELETE FROM "a""b"`, want: sqliteforeignkeys.RowWrite{Table: `a"b`}},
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
			want:      sqliteforeignkeys.RowWrite{Table: "t"},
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
