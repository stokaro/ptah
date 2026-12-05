package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/schemadiff"
)

// compareListedType compares the table t whose column c is declared with the
// type declared, spelled as a schema file writes it, with the table a read
// reports, whose column c is of the type currentType, spelled as the catalog
// writes it, and holds the collation held.
func compareListedType(c *qt.C, dialect, declared, currentType, held string) *difftypes.SchemaDiff {
	c.Helper()
	runtime := builtintest.Runtime()
	read := func() schemamodel.Database {
		database, _, err := sqlschema.ReadWith(c.Context(), []byte("CREATE TABLE t (id int PRIMARY KEY, c int NULL);"),
			dialect, nil, sqlschema.Options{Owners: runtime.SQL()})
		c.Assert(err, qt.IsNil)
		return database
	}
	desired, built := read(), read()
	for i := range desired.Fields {
		if desired.Fields[i].Name == "c" {
			desired.Fields[i].Type = declared
		}
	}
	current, err := goschematodb.ToDBSchema(c.Context(), &built, dialect, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(current.Tables, qt.HasLen, 1)
	for i := range current.Tables[0].Columns {
		if current.Tables[0].Columns[i].Name == "c" {
			column := &current.Tables[0].Columns[i]
			column.DataType, column.ColumnType, column.EffectiveCollate = "", currentType, held
		}
	}
	current.CharsetDefaultCollations = mysqlCharsetDefaults
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), &desired, current, catalog.ServerInfo{Dialect: dialect}, nil, runtime)
	c.Assert(err, qt.IsNil)
	return diff
}

// TestCompareListedType_AcceptsTheCatalogSpelling compares an ENUM or SET
// column declared in another spelling than the catalog's with the column a
// read reports. An Atlas HCL schema writes enum("ok","x"), and the catalog
// reports enum('ok','x'); the two are one type, so neither is a change.
// Compared as text, each apply planned a MODIFY COLUMN that changed nothing.
func TestCompareListedType_AcceptsTheCatalogSpelling(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range []struct {
			name, declared, current string
		}{
			{name: "an HCL enum", declared: `enum("ok","x")`, current: "enum('ok','x')"},
			{name: "an HCL set", declared: `set("a", "b")`, current: "set('a','b')"},
			{name: "spaces after the commas", declared: "ENUM('ok', 'x')", current: "enum('ok','x')"},
			{name: "quotes and a backslash", declared: `enum("it's", 'e\\f')`, current: `enum('it''s','e\\f')`},
		} {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)

				diff := compareListedType(c, dialect, test.declared, test.current, "")

				c.Assert(diff.TablesModified, qt.HasLen, 0)
			})
		}
	}
}

// TestCompareListedType_ReportsChangedValues is the control: a value added,
// removed, moved or changed in case is a type change, however the list is
// spelled. The server keeps a value as written, so a value in another case is
// another value; read in lower case, the change was never planned.
func TestCompareListedType_ReportsChangedValues(t *testing.T) {
	for _, test := range []struct {
		name, declared, current string
	}{
		{name: "a value added", declared: `enum("ok","x","y")`, current: "enum('ok','x')"},
		{name: "a value removed", declared: `set("a")`, current: "set('a','b')"},
		{name: "values moved", declared: `enum("x","ok")`, current: "enum('ok','x')"},
		{name: "a value in another case", declared: `ENUM('OK', 'x')`, current: "enum('ok','x')"},
		{name: "a value in another case in the catalog's spelling", declared: "enum('OK','x')", current: "enum('ok','x')"},
		{name: "a member in another case", declared: "SET('A','b')", current: "set('a','b')"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := compareListedType(c, "mysql", test.declared, test.current, "")

			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified[0].ColumnName, qt.Equals, "c")
			c.Assert(diff.TablesModified[0].ColumnsModified[0].Changes["type"], qt.Not(qt.Equals), "")
		})
	}
}

// TestCompareListedType_ReadsTheCharacterSetAfterTheList compares an ENUM or
// SET column whose declared type names a character set or a collation after
// its list with the column a read reports. The catalog reports the list
// without them and the column's collation apart, so the type is the list and
// the collation is the one the type names, or the default of the character set
// it names. A column that holds it is no change; compared as text, each apply
// planned a MODIFY COLUMN for it.
func TestCompareListedType_ReadsTheCharacterSetAfterTheList(t *testing.T) {
	for _, test := range []struct {
		name, declared, current, held string
	}{
		{name: "a character set", declared: "ENUM('ok', 'x') CHARACTER SET utf8mb4", current: "enum('ok','x')", held: "utf8mb4_0900_ai_ci"},
		{name: "a collation", declared: "SET('a', 'b') COLLATE utf8mb4_bin", current: "set('a','b')", held: "utf8mb4_bin"},
		{name: "both", declared: `enum("ok") charset latin1 collate latin1_bin`, current: "enum('ok')", held: "latin1_bin"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := compareListedType(c, "mysql", test.declared, test.current, test.held)

			c.Assert(diff.TablesModified, qt.HasLen, 0)
		})
	}
}

// TestCompareListedType_ReportsAChangedCharacterSet is the control: a column
// that holds another collation than the one its declared type names, or than
// the default of the character set it names, is a change of collation, and its
// type is not.
func TestCompareListedType_ReportsAChangedCharacterSet(t *testing.T) {
	for _, test := range []struct {
		name, declared, current, held, want string
	}{
		{
			name:     "another character set",
			declared: "ENUM('ok', 'x') CHARACTER SET latin1", current: "enum('ok','x')", held: "utf8mb4_0900_ai_ci",
			want: "utf8mb4_0900_ai_ci -> latin1_swedish_ci",
		},
		{
			name:     "another collation",
			declared: "SET('a', 'b') COLLATE utf8mb4_bin", current: "set('a','b')", held: "utf8mb4_0900_ai_ci",
			want: "utf8mb4_0900_ai_ci -> utf8mb4_bin",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := compareListedType(c, "mysql", test.declared, test.current, test.held)

			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified[0].Changes, qt.DeepEquals, map[string]string{"collation": test.want})
		})
	}
}
