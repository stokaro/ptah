package yamlschema_test

import (
	"regexp"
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
		{name: "a quoted key with a doubled quote", tables: "  '\"rv\"\".v\"':\n", wantName: `rv".v`},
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

// A table name that names a schema some other way, or has nothing on one side
// of its dot, is refused with advice that fits what was written: a qualified
// name is split into the schema field and the key, quoting a part that needs
// it, and a name no reference splits in two is told to quote the whole name.
// Read without the refusal, `"a".b` named a table literally called "a".b.
func TestParse_DottedTableName_FailurePathAdvice(t *testing.T) {
	tests := []struct {
		name, tables, want string
	}{
		{
			name: "a quoted schema and a bare name", tables: "  v:\n    name: '\"a\".b'\n",
			want: `table name "\"a\".b" holds a dot, which a table entry would keep as one name while a reference to it reads "\"a\".b" ` +
				`as table "b" in "a": write "a" in the table's schema field and "b" as its key, ` +
				`or write the name as one quoted identifier, '"""a"".b"', to keep the dot`,
		},
		{
			name: "two quoted parts", tables: "  v:\n    name: '\"a\".\"b\"'\n",
			want: `table name "\"a\".\"b\"" holds a dot, which a table entry would keep as one name while a reference to it reads ` +
				`"\"a\".\"b\"" as table "b" in "a": write "a" in the table's schema field and "b" as its key, ` +
				`or write the name as one quoted identifier, '"""a"".""b"""', to keep the dot`,
		},
		{
			name: "a bare schema and a quoted name", tables: "  'a.\"b\"':\n",
			want: `table name "a.\"b\"" holds a dot, which a table entry would keep as one name while a reference to it reads ` +
				`"a.\"b\"" as table "b" in "a": write "a" in the table's schema field and "b" as its key, ` +
				`or write the name as one quoted identifier, '"a.""b"""', to keep the dot`,
		},
		{
			name: "a quoted name that keeps a space", tables: "  v:\n    name: '\"a\".\" b\"'\n",
			want: `table name "\"a\".\" b\"" holds a dot, which a table entry would keep as one name while a reference to it reads ` +
				`"\"a\".\" b\"" as table " b" in "a": write "a" in the table's schema field and "\" b\"" as its key, ` +
				`or write the name as one quoted identifier, '"""a""."" b"""', to keep the dot`,
		},
		{
			name: "nothing after the dot", tables: "  'a.':\n",
			want: `table name "a." holds a dot, which a table entry would keep as one name while a reference to a table reads ` +
				`a dot as the end of its schema's name: write the table's own name as its key and its schema in the schema field, ` +
				`or write the name as one quoted identifier, '"a."', to keep the dot`,
		},
		{
			name: "nothing before the dot", tables: "  '.b':\n",
			want: `table name ".b" holds a dot, which a table entry would keep as one name while a reference to a table reads ` +
				`a dot as the end of its schema's name: write the table's own name as its key and its schema in the schema field, ` +
				`or write the name as one quoted identifier, '".b"', to keep the dot`,
		},
		{
			name: "three parts", tables: "  a.b.c:\n",
			want: `table name "a.b.c" holds a dot, which a table entry would keep as one name while a reference to a table reads ` +
				`a dot as the end of its schema's name: write the table's own name as its key and its schema in the schema field, ` +
				`or write the name as one quoted identifier, '"a.b.c"', to keep the dot`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			document := "tables:\n" + test.tables + "    columns:\n      id: {type: UInt64, primary: true}\n"

			db, err := yamlschema.Parse(t.Context(), yamlext.None(), []byte(document))

			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidAttributeValue)
			c.Assert(err, qt.ErrorMatches, `table ".*": invalid annotation attribute value: `+regexp.QuoteMeta(test.want))
			c.Assert(db, qt.IsNil)
		})
	}
}
