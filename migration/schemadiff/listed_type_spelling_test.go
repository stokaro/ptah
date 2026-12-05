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
// reports, whose column c is of the type current, spelled as the catalog
// writes it.
func compareListedType(c *qt.C, dialect, declared, current string) *difftypes.SchemaDiff {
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
	held, err := goschematodb.ToDBSchema(c.Context(), &built, dialect, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(held.Tables, qt.HasLen, 1)
	for i := range held.Tables[0].Columns {
		if held.Tables[0].Columns[i].Name == "c" {
			held.Tables[0].Columns[i].DataType, held.Tables[0].Columns[i].ColumnType = "", current
		}
	}
	held.CharsetDefaultCollations = mysqlCharsetDefaults
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), &desired, held, catalog.ServerInfo{Dialect: dialect}, nil, runtime)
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

				diff := compareListedType(c, dialect, test.declared, test.current)

				c.Assert(diff.TablesModified, qt.HasLen, 0)
			})
		}
	}
}

// TestCompareListedType_ReportsChangedValues is the control: a value added,
// removed, moved or changed in case is a type change, however the list is
// spelled.
func TestCompareListedType_ReportsChangedValues(t *testing.T) {
	for _, test := range []struct {
		name, declared, current string
	}{
		{name: "a value added", declared: `enum("ok","x","y")`, current: "enum('ok','x')"},
		{name: "a value removed", declared: `set("a")`, current: "set('a','b')"},
		{name: "values moved", declared: `enum("x","ok")`, current: "enum('ok','x')"},
		{name: "a value in another case", declared: `ENUM('OK', 'x')`, current: "enum('ok','x')"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := compareListedType(c, "mysql", test.declared, test.current)

			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified[0].ColumnName, qt.Equals, "c")
			c.Assert(diff.TablesModified[0].ColumnsModified[0].Changes["type"], qt.Not(qt.Equals), "")
		})
	}
}
