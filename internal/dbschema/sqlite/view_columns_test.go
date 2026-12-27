package sqlite_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/engine/builtin"
	"ptah.run/internal/dbschema/sqlite"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/schemadiff"
)

func TestReadKeepsAnExplicitViewColumnList(t *testing.T) {
	c := qt.New(t)
	db := openMemoryDB(t)
	table := "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)"
	view := `CREATE VIEW "pay AS listed" ("the id", amount) AS SELECT id, a FROM t`
	execSQL(t, db, table)
	execSQL(t, db, view)

	read, err := sqlite.NewSQLiteReader(db, "main").ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(read.Views, qt.HasLen, 1)
	c.Assert(read.Views[0].Body, qt.Equals, `SELECT id AS "the id", a AS amount FROM t`)
	desired, _, err := sqlschema.Read([]byte(table+";"+view+";"), "sqlite")
	c.Assert(err, qt.IsNil)
	runtime, err := builtin.New()
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDialect(t.Context(), &desired, read, "sqlite", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.ViewsModified, qt.HasLen, 0)
}

// TestReadReportsAStarWithAnExplicitViewColumnList reads a view whose names its
// query cannot take. The view stays in the read with its query, and a record
// names it, so the rest of the database is still compared.
func TestReadReportsAStarWithAnExplicitViewColumnList(t *testing.T) {
	c := qt.New(t)
	db := openMemoryDB(t)
	table := "CREATE TABLE t (id INTEGER PRIMARY KEY)"
	execSQL(t, db, table)
	execSQL(t, db, `CREATE VIEW "seen AS" /* AS */ (n) AS SELECT * FROM t`)

	read, err := sqlite.NewSQLiteReader(db, "main").ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(read.UnreadViews, qt.HasLen, 0)
	c.Assert(read.Views, qt.HasLen, 1)
	c.Assert(read.Views[0].Body, qt.Equals, "SELECT * FROM t")
	c.Assert(read.UnmodeledObjects, qt.HasLen, 1)
	c.Assert(read.UnmodeledObjects[0].Kind+" "+read.UnmodeledObjects[0].Name+" "+read.UnmodeledObjects[0].PropertyOf, qt.Equals, "view column list seen AS view")
	c.Assert(read.UnmodeledObjects[0].Reason, qt.Contains, "star")

	desired, _, err := sqlschema.Read([]byte(table+`;CREATE VIEW "seen AS" AS SELECT * FROM t;`), "sqlite")
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDialect(t.Context(), &desired, read, "sqlite", must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	c.Assert(diff.HasChanges(), qt.IsFalse)
}
