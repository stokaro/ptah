package sqlite_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/sqlite"
)

// SQLite compares names without the case of ASCII letters, so a foreign key
// whose DDL writes `(X)` over a column x keeps the name and the deferral the
// DDL gave it. Read by exact text, it took an invented name, and every
// comparison with the file rebuilt the table (stokaro/ptah#7689).
func TestReader_ForeignKeyColumnsInAnotherCase(t *testing.T) {
	c := qt.New(t)
	db := openMemoryDB(t)
	execSQL(t, db, `CREATE TABLE p (a int, b int, PRIMARY KEY (a, b))`)
	execSQL(t, db, `CREATE TABLE t (x int, y int,
		CONSTRAINT t_xy FOREIGN KEY (X, Y) REFERENCES p (A, B) DEFERRABLE INITIALLY DEFERRED)`)

	schema, err := sqlite.NewSQLiteReader(db, "main").ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)

	fk := findConstraint(schema.Constraints, "t_xy")
	c.Assert(fk, qt.IsNotNil)
	c.Assert(fk.ColumnNames, qt.DeepEquals, []string{"x", "y"})
	c.Assert(fk.Deferrable, qt.IsTrue)
}

// Each of two named keys keeps its own name where the DDL writes its column in
// another case.
func TestReader_NamedUniqueColumnsInAnotherCase(t *testing.T) {
	c := qt.New(t)
	db := openMemoryDB(t)
	execSQL(t, db, `CREATE TABLE t (a int, b int, CONSTRAINT t_a UNIQUE (A), CONSTRAINT t_b UNIQUE (B))`)

	schema, err := sqlite.NewSQLiteReader(db, "main").ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)

	a := findConstraint(schema.Constraints, "t_a")
	c.Assert(a, qt.IsNotNil)
	c.Assert(a.ColumnNames, qt.DeepEquals, []string{"a"})
	b := findConstraint(schema.Constraints, "t_b")
	c.Assert(b, qt.IsNotNil)
	c.Assert(b.ColumnNames, qt.DeepEquals, []string{"b"})
}

func TestReader_UnnamedUniqueKeepsItsOwnIdentity(t *testing.T) {
	c := qt.New(t)
	db := openMemoryDB(t)
	execSQL(t, db, `CREATE TABLE t (id integer, v integer,
		PRIMARY KEY (ID, V), CONSTRAINT t_id UNIQUE (ID), UNIQUE (V))`)

	schema, err := sqlite.NewSQLiteReader(db, "main").ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	unnamed := findConstraint(schema.Constraints, "sqlite_autoindex_t_3")
	c.Assert(unnamed, qt.IsNotNil)
	c.Assert(unnamed.ColumnNames, qt.DeepEquals, []string{"v"})
	c.Assert(unnamed.GeneratedName, qt.IsTrue)
	named := findConstraint(schema.Constraints, "t_id")
	c.Assert(named, qt.IsNotNil)
	c.Assert(named.ColumnNames, qt.DeepEquals, []string{"id"})
	c.Assert(named.GeneratedName, qt.IsFalse)
}
