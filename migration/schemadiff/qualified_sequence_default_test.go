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

// compareSequenceDefault compares, on MariaDB, the table t whose column a
// defaults to declared with the table a read reports, whose column a defaults
// to stored. A read of one database names it current and names no schema; a
// read of the whole server names no current database and names the table's
// database as its schema.
func compareSequenceDefault(c *qt.C, declared, stored, current, schema string) *difftypes.SchemaDiff {
	c.Helper()
	runtime := builtintest.Runtime()
	read := func(source string) schemamodel.Database {
		database, _, err := sqlschema.ReadWith(c.Context(), []byte(source), "mariadb", nil, sqlschema.Options{Owners: runtime.SQL()})
		c.Assert(err, qt.IsNil)
		return database
	}
	desired := read("CREATE TABLE t (id int PRIMARY KEY, a bigint DEFAULT " + declared + ");")
	built := read("CREATE TABLE t (id int PRIMARY KEY, a bigint);")
	held, err := goschematodb.ToDBSchema(c.Context(), &built, "mariadb", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(held.Tables, qt.HasLen, 1)
	for i := range held.Tables[0].Columns {
		if held.Tables[0].Columns[i].Name == "a" {
			held.Tables[0].Columns[i].ColumnDefault = new(stored)
		}
	}
	held.CurrentDatabase = current
	desired.Tables[0].Schema, held.Tables[0].Schema = schema, schema
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), &desired, held, catalog.ServerInfo{Dialect: "mariadb"}, nil, runtime)
	c.Assert(err, qt.IsNil)
	return diff
}

// TestCompareSequenceDefault_AcceptsTheStoredReference compares a default that
// reads a sequence with the reference MariaDB 12.3 stores for it. MariaDB
// stores the reference qualified and quoted, nextval(`app`.`s`), and a read of
// one database takes its own name off it. A declared reference qualified by
// the table's database, or by another, is the stored one, so none of them is
// a change; compared as written, each was planned again on every apply.
func TestCompareSequenceDefault_AcceptsTheStoredReference(t *testing.T) {
	for _, test := range []struct {
		name, declared, stored, current, schema string
	}{
		{name: "one database, its own name", declared: "(NEXTVAL(app.s))", stored: "nextval(`s`)", current: "app"},
		{name: "one database, its own name quoted", declared: "(NEXTVAL(`app`.`s`))", stored: "nextval(`s`)", current: "app"},
		{name: "one database, another database", declared: "(NEXTVAL(crm.s2))", stored: "nextval(`crm`.`s2`)", current: "app"},
		{name: "one database, no qualifier", declared: "(NEXTVAL(s))", stored: "nextval(`s`)", current: "app"},
		{name: "the whole server, the table's database", declared: "(NEXTVAL(app.s))", stored: "nextval(`app`.`s`)", schema: "app"},
		{name: "the whole server, another database", declared: "(NEXTVAL(crm.s2))", stored: "nextval(`crm`.`s2`)", schema: "app"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := compareSequenceDefault(c, test.declared, test.stored, test.current, test.schema)

			c.Assert(diff.TablesModified, qt.HasLen, 0)
		})
	}
}

// TestCompareSequenceDefault_ReportsAnotherSequence is the control: a default
// that reads a sequence of another database, or another sequence, than the
// stored one is a change of default.
func TestCompareSequenceDefault_ReportsAnotherSequence(t *testing.T) {
	for _, test := range []struct {
		name, declared, stored, current, schema string
	}{
		{name: "another database than the stored one", declared: "(NEXTVAL(crm.s))", stored: "nextval(`s`)", current: "app"},
		{name: "the read's own database over another", declared: "(NEXTVAL(app.s2))", stored: "nextval(`crm`.`s2`)", current: "app"},
		{name: "another sequence", declared: "(NEXTVAL(app.s3))", stored: "nextval(`app`.`s`)", schema: "app"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := compareSequenceDefault(c, test.declared, test.stored, test.current, test.schema)

			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified[0].ColumnName, qt.Equals, "a")
		})
	}
}
