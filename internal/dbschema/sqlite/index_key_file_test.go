package sqlite_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/dbschema/sqlite"
	"ptah.run/internal/sqlschema"
)

// TestReader_ReadsAnIndexKeyAsAFileStatesIt builds an index in a database and
// reads the statement that built it as a schema file. The two give the same
// keys: SQLite keeps the text of the statement, and a key one of the readers
// splits and the other keeps as text is built again by every apply.
func TestReader_ReadsAnIndexKeyAsAFileStatesIt(t *testing.T) {
	const table = "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER)"
	for _, keys := range []string{
		"a DESC, b",
		"a COLLATE NOCASE",
		"b DESC, a COLLATE NOCASE",
		"a COLLATE NOCASE, b DESC",
		"a COLLATE NOCASE DESC, b DESC",
		"b DESC, a COLLATE RTRIM ASC",
		"lower(a), b DESC",
		"lower(a) DESC, b",
		"lower(a) COLLATE NOCASE, b DESC",
		"n DESC, lower(a) COLLATE NOCASE DESC",
		"(a || b) DESC, n",
	} {
		t.Run(keys, func(t *testing.T) {
			c := qt.New(t)
			statement := "CREATE INDEX i ON t (" + keys + ")"
			db := openMemoryDB(t)
			execSQL(t, db, table)
			execSQL(t, db, statement)
			file, _, err := sqlschema.Read([]byte(table+";\n"+statement+";\n"), platform.SQLite)
			c.Assert(err, qt.IsNil)
			c.Assert(file.Indexes, qt.HasLen, 1)

			schema, err := sqlite.NewSQLiteReader(db, "main").ReadSchemaContext(t.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(schema.Indexes, qt.HasLen, 1)
			declared := make([]catalog.IndexPart, 0, len(schema.Indexes[0].Parts))
			for _, part := range file.Indexes[0].Parts {
				declared = append(declared, catalog.IndexPart{Name: part.Name, Expr: part.Expr, Desc: part.Desc})
			}
			c.Assert(schema.Indexes[0].Parts, qt.DeepEquals, declared)
		})
	}
}
