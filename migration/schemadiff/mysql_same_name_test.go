package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/schemadiff"
)

// compareDeclaredDefault compares a SQL schema declaring column with a database
// whose catalog reports reported as the column's default, and returns the
// number of modified tables.
func TestCompareMySQLSharedConstraintName(t *testing.T) {
	const parent = "CREATE TABLE p (id INT PRIMARY KEY); "
	const child = "CREATE TABLE c (id INT PRIMARY KEY,a INT"
	const unique = ", CONSTRAINT same UNIQUE (a)"
	const foreign = ", CONSTRAINT same FOREIGN KEY (a) REFERENCES p(id)"
	const create = parent + child + unique + foreign + ");"
	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range []struct {
			name, sql                    string
			removals, additions, indexes int
		}{
			{"unchanged", create, 0, 0, 0},
			{"add unrelated table", create + "CREATE TABLE u (id INT);", 0, 1, 0},
			{"drop unique", parent + child + foreign + ");", 1, 0, 1},
			{"drop foreign key", parent + child + unique + ");", 1, 0, 0},
		} {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				runtime := builtintest.Runtime()
				opts := sqlschema.Options{Owners: runtime.SQL()}
				original, _, err := sqlschema.ReadWith(t.Context(), []byte(create), dialect, nil, opts)
				c.Assert(err, qt.IsNil)
				current, err := goschematodb.ToDBSchema(t.Context(), &original, dialect, runtime)
				c.Assert(err, qt.IsNil)
				// The live catalog reports the index supporting the UNIQUE too.
				current.Indexes = []catalog.Index{{TableName: "c", Name: "same", Columns: []string{"a"}, IsUnique: true}}
				desired, _, err := sqlschema.ReadWith(t.Context(), []byte(test.sql), dialect, nil, opts)
				c.Assert(err, qt.IsNil)
				diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), &desired, current, catalog.ServerInfo{Dialect: dialect}, nil, runtime)
				c.Assert(err, qt.IsNil)
				c.Assert(diff.TablesAdded, qt.HasLen, test.additions)
				c.Assert(diff.ConstraintsRemoved, qt.HasLen, test.removals)
				c.Assert(diff.IndexesAdded, qt.HasLen, test.indexes)
				c.Assert(diff.HasChanges(), qt.Equals, test.removals+test.additions > 0)
			})
		}
	}
}
