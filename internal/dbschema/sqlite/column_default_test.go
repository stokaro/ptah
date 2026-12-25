package sqlite_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/sqlite"
)

// SQLite keeps a default as written and reads a quoted name or a bare word as
// the string it names, so the column reports that string. A keyword, a literal
// and an expression are reported as SQLite keeps them (stokaro/ptah#7733).
func TestReaderColumnDefaults(t *testing.T) {
	c := qt.New(t)
	db := openMemoryDB(t)
	execSQL(t, db, `CREATE TABLE t (
		a TEXT DEFAULT "",
		b TEXT DEFAULT "new",
		c TEXT DEFAULT [x y],
		d TEXT DEFAULT abc,
		e TEXT DEFAULT '""',
		f TEXT DEFAULT CURRENT_TIMESTAMP,
		g INTEGER DEFAULT (1 + 2),
		h TEXT DEFAULT NULL
	)`)

	schema, err := sqlite.NewSQLiteReader(db, "main").ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	table := findTable(schema.Tables, "t")
	c.Assert(table, qt.IsNotNil)
	defaults := make([]string, 0, len(table.Columns))
	for _, column := range table.Columns {
		c.Assert(column.ColumnDefault, qt.IsNotNil, qt.Commentf("%s", column.Name))
		defaults = append(defaults, *column.ColumnDefault)
	}
	c.Assert(defaults, qt.DeepEquals, []string{
		"''", "'new'", "'x y'", "'abc'", `'""'`, "CURRENT_TIMESTAMP", "1 + 2", "NULL",
	})
}
