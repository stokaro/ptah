package yamlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/core/yamlext"
	"ptah.run/core/yamlschema"
)

// A table's database or schema is its schema field, and a name that holds a
// dot keeps it when it is written as one quoted identifier. A dotted key with
// a name field of its own names the table by that field.
func TestParse_DottedTableName_HappyPath(t *testing.T) {
	tests := []struct {
		name, tables         string
		wantSchema, wantName string
	}{
		{name: "the schema field", tables: "  v:\n    schema: rv_q\n", wantSchema: "rv_q", wantName: "v"},
		{name: "a quoted key", tables: "  '\"rv_q.v\"':\n    schema: rv_q\n", wantSchema: "rv_q", wantName: "rv_q.v"},
		{name: "a quoted name field", tables: "  v:\n    name: '\"rv_q.v\"'\n", wantName: "rv_q.v"},
		{name: "a dotted key with a plain name", tables: "  rv_q.v:\n    name: v\n", wantName: "v"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			document := "tables:\n" + test.tables + "    columns:\n      id: {type: UInt64, primary: true}\n"

			db, err := yamlschema.Parse(t.Context(), yamlext.None(), []byte(document))

			c.Assert(err, qt.IsNil)
			c.Assert(db.Tables, qt.HasLen, 1)
			c.Assert(db.Tables[0].Schema, qt.Equals, test.wantSchema)
			c.Assert(db.Tables[0].Name, qt.Equals, test.wantName)
		})
	}
}

// A bare table name that holds a dot is refused, in the key and in the name
// field alike. Every reference to a table reads `rv_q.v` as table v in rv_q,
// and kept whole, the name created a table no such reference reaches.
func TestParse_DottedTableName_FailurePath(t *testing.T) {
	tests := []struct {
		name, tables string
	}{
		{name: "a dotted key", tables: "  rv_q.v:\n"},
		{name: "a dotted name field", tables: "  v:\n    name: rv_q.v\n"},
		{name: "a dotted key beside a schema field", tables: "  rv_q.v:\n    schema: rv_q\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			document := "tables:\n" + test.tables + "    columns:\n      id: {type: UInt64, primary: true}\n"

			db, err := yamlschema.Parse(t.Context(), yamlext.None(), []byte(document))

			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidAttributeValue)
			c.Assert(err, qt.ErrorMatches, `table ".*": invalid annotation attribute value: table name "rv_q.v" holds a dot, which a table entry would keep as one name `+
				`while a reference to it reads "rv_q.v" as table "v" in "rv_q": write "rv_q" in the table's schema field and "v" as its key, `+
				`or write the name as one quoted identifier, '"rv_q.v"', to keep the dot`)
			c.Assert(db, qt.IsNil)
		})
	}
}
