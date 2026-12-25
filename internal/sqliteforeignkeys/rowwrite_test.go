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
		{statement: `DELETE FROM t WHERE id = 1`, want: sqliteforeignkeys.RowWrite{Table: "t", Removes: true}},
		{statement: `delete from "main"."T"`, want: sqliteforeignkeys.RowWrite{Table: "T", Removes: true}},
		{statement: "/* c */ DELETE FROM [a b]", want: sqliteforeignkeys.RowWrite{Table: "a b", Removes: true}},
		{statement: `REPLACE INTO t VALUES (1)`, want: sqliteforeignkeys.RowWrite{Table: "t", Removes: true}},
		{statement: `INSERT OR REPLACE INTO main.t VALUES (1)`, want: sqliteforeignkeys.RowWrite{Table: "t", Removes: true}},
		{statement: `INSERT OR IGNORE INTO t VALUES (1)`, want: sqliteforeignkeys.RowWrite{Table: "t"}},
		{statement: `INSERT INTO t SELECT * FROM u`, want: sqliteforeignkeys.RowWrite{Table: "t"}},
		{
			statement: `INSERT INTO t (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET id = 9 WHERE id = 1`,
			want:      sqliteforeignkeys.RowWrite{Table: "t", Assigned: []string{"id", "=", "9"}},
		},
		{
			statement: `UPDATE t SET "id" = id + 1, a = (SELECT b FROM u WHERE c = 1) WHERE x = 1`,
			want: sqliteforeignkeys.RowWrite{Table: "t", Assigned: []string{
				"id", "=", "id", "+", "1", ",", "a", "=", "(", "SELECT", "b", "FROM", "u", "WHERE", "c", "=", "1", ")",
			}},
		},
		{statement: `UPDATE OR REPLACE t SET a = 1`, want: sqliteforeignkeys.RowWrite{Table: "t", Removes: true, Assigned: []string{"a", "=", "1"}}},
		{statement: `UPDATE main.t AS p SET a = 1 FROM u`, want: sqliteforeignkeys.RowWrite{Table: "t", Assigned: []string{"a", "=", "1"}}},
		{
			statement: `WITH d (id) AS (SELECT id FROM u) DELETE FROM t WHERE id IN (SELECT id FROM d)`,
			want:      sqliteforeignkeys.RowWrite{Table: "t", Removes: true},
		},
		{statement: `DROP TABLE t`, want: sqliteforeignkeys.RowWrite{Table: "t", Removes: true}},
		{statement: `DROP TABLE IF EXISTS main."t"`, want: sqliteforeignkeys.RowWrite{Table: "t", Removes: true}},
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
		`CREATE TABLE t (id INT)`, `DROP INDEX t`, `DROP TABLE`, `DELETE`, `PRAGMA foreign_keys = off`,
	} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)

			got, ok := sqliteforeignkeys.ReadRowWrite(statement)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.DeepEquals, sqliteforeignkeys.RowWrite{})
		})
	}
}
