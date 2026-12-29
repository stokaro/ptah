package sqlite_test

import (
	"database/sql"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/sqlite"
)

// TestReaderTriggerHeader_HappyPath reads triggers whose stored text names
// the table qualified, quoted, or after an UPDATE column list. SQLite stores
// the text of CREATE TRIGGER as written: measured on sqlite3 3.54.0,
// sqlite_schema holds `ON main."my t"` and `ON [main].[T2]` verbatim, with
// tbl_name `my t` and `T2`. Read from the text, `"main"."t"` was one table
// name holding the quotes and the dot, so the trigger read back hung on a
// table that does not exist and every plan created it again; and an UPDATE OF
// list matched no head at all, so the trigger read back had no timing and its
// whole statement as its body.
func TestReaderTriggerHeader_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		tables  string
		trigger string
		// want is the trigger read back as `<table>|<timing>|<event>|<for each>|<body>`.
		want string
	}{
		{
			name: "default timing", tables: "CREATE TABLE t (a INTEGER PRIMARY KEY)", trigger: "CREATE TRIGGER g DELETE ON t BEGIN SELECT 1; END", want: "t|BEFORE|DELETE|ROW|BEGIN SELECT 1; END",
		}, {name: "header comments", tables: "CREATE TABLE t (a INTEGER PRIMARY KEY)", trigger: "CREATE TRIGGER g AFTER /* timing */ INSERT -- event\nON t BEGIN SELECT '--'; END", want: "t|AFTER|INSERT|ROW|BEGIN SELECT '--'; END"},
		{name: "a table qualified with main",
			tables:  "CREATE TABLE t (a INTEGER PRIMARY KEY)",
			trigger: "CREATE TRIGGER g AFTER INSERT ON main.t BEGIN SELECT 1; END",
			want:    "t|AFTER|INSERT|ROW|BEGIN SELECT 1; END",
		},
		{
			name:    "a quoted table qualified with main",
			tables:  `CREATE TABLE "my t" (a INTEGER PRIMARY KEY)`,
			trigger: `CREATE TRIGGER g BEFORE DELETE ON "main"."my t" FOR EACH ROW BEGIN SELECT 1; END`,
			want:    "my t|BEFORE|DELETE|ROW|BEGIN SELECT 1; END",
		},
		{
			name:    "a bracketed table qualified with a spaced dot",
			tables:  "CREATE TABLE T2 (a INTEGER PRIMARY KEY)",
			trigger: "CREATE TRIGGER g AFTER INSERT ON [main] . [T2] BEGIN SELECT 1; END",
			want:    "T2|AFTER|INSERT|ROW|BEGIN SELECT 1; END",
		},
		{
			name:    "an UPDATE column list",
			tables:  `CREATE TABLE t (a INTEGER PRIMARY KEY, "B c" INTEGER, d INTEGER)`,
			trigger: `CREATE TRIGGER g AFTER UPDATE OF "B c", d ON main.t BEGIN SELECT 1; END`,
			want:    `t|AFTER|UPDATE OF "B c", d|ROW|BEGIN SELECT 1; END`,
		},
		{
			name:    "a view under INSTEAD OF",
			tables:  "CREATE TABLE t (a INTEGER PRIMARY KEY); CREATE VIEW v AS SELECT a FROM t",
			trigger: "CREATE TRIGGER g INSTEAD OF INSERT ON main.v BEGIN SELECT 1; END",
			want:    "v|INSTEAD OF|INSERT|ROW|BEGIN SELECT 1; END",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := sql.Open("sqlite", ":memory:")
			c.Assert(err, qt.IsNil)
			t.Cleanup(func() { _ = db.Close() })
			// Each connection to :memory: opens a database of its own.
			db.SetMaxOpenConns(1)
			_, err = db.ExecContext(t.Context(), test.tables)
			c.Assert(err, qt.IsNil)
			_, err = db.ExecContext(t.Context(), test.trigger)
			c.Assert(err, qt.IsNil)

			schema, err := sqlite.NewSQLiteReader(db, "main").ReadSchemaContext(t.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(schema.Triggers, qt.HasLen, 1)
			got := schema.Triggers[0]
			c.Assert(got.Name, qt.Equals, "g")
			c.Assert(got.Schema, qt.Equals, "")
			c.Assert(got.Table+"|"+got.Timing+"|"+got.Event+"|"+got.ForEach+"|"+got.Body, qt.Equals, test.want)
		})
	}
}
