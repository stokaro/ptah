package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config"
)

// TestQualifiedTypeName_ACatalogNameKeepsItsDot pins that a name the catalog
// reports beside its schema is one name: a dot in it separates nothing.
func TestQualifiedTypeName_ACatalogNameKeepsItsDot(t *testing.T) {
	tests := []struct {
		name, declared, schema string
		changes                int
	}{
		{name: "the name in quotes", declared: `"level.v"`, schema: "s"},
		{name: "the name in quotes with its schema", declared: `"s"."level.v"`, schema: "s"},
		{name: "a schema and a name", declared: "level.v", schema: "s", changes: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := qualifiedTypeDiff(c, test.declared, "level.v", test.schema)

			c.Assert(diff.TablesModified, qt.HasLen, test.changes)
		})
	}
}

// TestColumnSpellings_SettlesNoTypeOfAnotherSchema pins what the server's own
// spelling of a declared type settles. The server leaves the schema out of a
// type its search path finds, so one word may name the declared type and the
// type of the column, which are in two schemas. A quoted name keeps its letter
// case.
func TestColumnSpellings_SettlesNoTypeOfAnotherSchema(t *testing.T) {
	tests := []struct {
		name                 string
		declared, spelling   string
		heldName, heldSchema string
		changes              int
	}{
		{name: "the declared schema", declared: "ext.geometry(point,4326)", spelling: "geometry(Point,4326)", heldName: "geometry(Point,4326)", heldSchema: "ext"},
		{name: "another schema", declared: "ext.geometry(point,4326)", spelling: "geometry(Point,4326)", heldName: "geometry(Point,4326)", heldSchema: "gis", changes: 1},
		{name: "another letter case", declared: `"Mood"`, spelling: `"Mood"`, heldName: `"mood"`, heldSchema: "public", changes: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := spelledTable(test.declared, "", "USER-DEFINED", "")
			held := &current.Tables[0].Columns[1]
			held.UDTName, held.FormattedType, held.UDTSchema = "held", test.heldName, test.heldSchema

			diff := spellingsDiff(desired, current, map[string]config.ColumnSpelling{spelledColumnKey: {Type: test.spelling, Resolved: true}})

			c.Assert(diff.TablesModified, qt.HasLen, test.changes)
		})
	}
}
