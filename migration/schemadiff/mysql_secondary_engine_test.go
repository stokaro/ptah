package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dialect/mysql/mysqlsecondary"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/schemadiff"
)

// A column the server keeps out of the secondary engine is modified with the
// attribute its declaration leaves out, and the attribute alone is a change of
// the column when the declaration states it.
func TestCompare_MySQLNotSecondaryColumn(t *testing.T) {
	for _, test := range []struct {
		name, declared, held string
		want                 map[string]string
	}{
		{"a wider column that leaves it out", "CREATE TABLE t (id int, s varchar(40));", "CREATE TABLE t (id int, s varchar(20) NOT SECONDARY);",
			map[string]string{"type": "varchar(20) -> varchar(40)"}},
		{"a column that adds it", "CREATE TABLE t (id int, s varchar(20) NOT SECONDARY);", "CREATE TABLE t (id int, s varchar(20));",
			map[string]string{"not_secondary": "false -> true"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := readDeclaration(c, test.declared, "mysql")
			current := readDeclaration(c, test.held, "mysql")

			diff, err := schemadiff.CompareSchemas(t.Context(), &desired, &current, "mysql", builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			change := diff.TablesModified[0].ColumnsModified[0]
			c.Assert(change.Changes, qt.DeepEquals, test.want)
			excluded, stated, err := mysqlsecondary.Column(change.Desired.Facets)
			c.Assert(err, qt.IsNil)
			c.Assert(stated, qt.IsTrue)
			c.Assert(excluded, qt.IsTrue)
		})
	}
}

// A table that leaves its secondary engine or a column's NOT SECONDARY out is
// in sync with one that has them.
func TestCompare_MySQLSecondaryEngineLeftOut(t *testing.T) {
	c := qt.New(t)
	desired := readDeclaration(c, "CREATE TABLE t (id int, s varchar(20));", "mysql")
	current := readDeclaration(c, "CREATE TABLE t (id int, s varchar(20) NOT SECONDARY) SECONDARY_ENGINE=RAPID;", "mysql")

	diff, err := schemadiff.CompareSchemas(t.Context(), &desired, &current, "mysql", builtintest.Runtime())

	c.Assert(err, qt.IsNil)
	c.Assert(diff.HasChanges(), qt.IsFalse)
}
