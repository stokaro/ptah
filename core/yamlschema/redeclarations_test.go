package yamlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/yamlschema"
)

func TestParse_RejectsConflictingResolvedNames(t *testing.T) {
	for _, test := range []struct{ name, document, want string }{
		{
			name: "tables",
			document: `tables:
  accounts:
    name: users
    columns: {id: {type: INTEGER}}
  users:
    columns: {id: {type: INTEGER}, email: {type: TEXT}}
`,
			want: `.*table "users".*table entry "accounts".*table entry "users".*`,
		},
		{
			name: "columns",
			document: `tables:
  items:
    columns: {code: {type: TEXT}, number: {name: code, type: INTEGER}}
`,
			want: `.*column "code".*columns entry "code".*columns entry "number".*`,
		},
		{
			name: "columns and fields",
			document: `tables:
  items:
    columns: {code: {type: TEXT}}
    fields: {number: {name: code, type: INTEGER}}
`,
			want: `.*column "code".*columns entry "code".*fields entry "number".*`,
		},
		{
			name: "views",
			document: `views:
  left: {name: v, body: SELECT 1}
  right: {name: v, body: SELECT 2}
`,
			want: `.*view "v".*view entry "left".*view entry "right".*`,
		},
		{
			name: "materialized views",
			document: `matviews:
  left: {name: v, body: SELECT 1}
  right: {name: v, body: SELECT 2}
`,
			want: `.*materialized view "v".*materialized view entry "left".*materialized view entry "right".*`,
		},
		{
			name: "indexes on one table",
			document: `tables:
  items:
    columns: {a: {type: TEXT}, b: {type: TEXT}}
    indexes:
      left: {name: lookup, fields: [a]}
      right: {name: lookup, fields: [b]}
`,
			want: `.*index "lookup" on "items".*index entry "left".*index entry "right".*`,
		},
		{
			name: "nested and standalone indexes",
			document: `tables:
  items:
    schema: app
    columns: {a: {type: TEXT}, b: {type: TEXT}}
    indexes: {left: {name: lookup, fields: [a]}}
indexes:
  right: {table: app.items, name: lookup, fields: [b]}
`,
			want: `.*index "lookup" on "app.items".*index entry "left".*index entry "right".*`,
		},
		{
			name: "functions with the same input signature",
			document: `functions:
  left: {name: count_items, parameters: qty int, returns: int, body: SELECT qty}
  right: {name: count_items, parameters: amount integer, returns: int, body: SELECT amount + 1}
`,
			want: `.*function "count_items\(integer\)".*function entry "left".*function entry "right".*`,
		},
		{
			name: "generated enums",
			document: `tables:
  order:
    columns: {item_status: {enum: [open, closed]}}
  order_item:
    columns: {status: {enum: [picked, shipped]}}
`,
			want: `.*enum "enum_order_item_status".*columns entry "item_status".*columns entry "status".*`,
		},
		{
			name: "generated and named enum",
			document: `enums: {enum_items_status: [active, inactive]}
tables:
  items:
    columns: {status: {enum: [new, used]}}
`,
			want: `.*enum "enum_items_status".*enum entry "enum_items_status".*columns entry "status".*`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := yamlschema.Parse(t.Context(), postgresOwners, []byte(test.document))
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(db, qt.IsNil)
		})
	}
}

func TestParse_KeepsDistinctResolvedNames(t *testing.T) {
	c := qt.New(t)
	db, err := yamlschema.Parse(t.Context(), postgresOwners, []byte(`
tables:
  first:
    schema: a
    name: items
    columns: {id: {type: INTEGER}, state: {enum: [open, closed]}}
    indexes: {lookup: {fields: [id]}}
  second:
    schema: b
    name: items
    columns: {id: {type: INTEGER}}
    indexes: {lookup: {fields: [id]}}
functions:
  by_id: {name: find_item, params: id INTEGER, returns: INTEGER, body: SELECT id}
  by_code: {name: find_item, params: code TEXT, returns: TEXT, body: SELECT code}
enums: {enum_first_state: [open, closed]}
`))
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 2)
	c.Assert(db.Indexes, qt.HasLen, 2)
	c.Assert(db.Functions, qt.HasLen, 2)
	c.Assert(db.Enums, qt.HasLen, 1)
	c.Assert(db.Enums[0].Name, qt.Equals, "enum_first_state")
	c.Assert(db.Enums[0].Values, qt.DeepEquals, []string{"open", "closed"})
}
