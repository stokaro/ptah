package yamlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/yamlext"
	"ptah.run/core/yamlschema"
)

// TestParse_AKeyOverAColumnOfAnotherSource_HappyPath holds keys that name a
// column the document does not declare. Each name stays as written: the document
// can be one source of several, and the merged schema is what the check of the
// names reads.
func TestParse_AKeyOverAColumnOfAnotherSource_HappyPath(t *testing.T) {
	c := qt.New(t)

	db, err := yamlschema.Parse(c.Context(), yamlext.None(), []byte(`
tables:
  no_columns:
    constraints:
      u: {type: UNIQUE, columns: [Email]}
      p: {type: PRIMARY KEY, columns: [id, "code "]}
      fk: {type: FOREIGN KEY, columns: [Owner], foreign_table: users, foreign_columns: [id]}
  some_columns:
    primary_key: [ID, tenant]
    columns:
      id: {type: INTEGER}
    constraints:
      some: {type: UNIQUE, columns: "Email , ID"}
  two_candidates:
    primary_key: [id]
    columns:
      Id: {type: INTEGER}
      ID: {type: INTEGER}
constraints:
  top: {type: UNIQUE, table: no_columns, columns: [Email]}
`))

	c.Assert(err, qt.IsNil)
	c.Assert(columnLists(db), qt.DeepEquals, map[string][]string{
		"columns of u":                  {"Email"},
		"columns of p":                  {"id", "code "},
		"columns of fk":                 {"Owner"},
		"foreign columns of fk":         {"id"},
		"primary key of some_columns":   {"id", "tenant"},
		"columns of some":               {"Email", "id"},
		"primary key of two_candidates": {"id"},
		"columns of top":                {"Email"},
	})
}

// TestParse_AKeyOverADeclaredColumn_HappyPath reads each name of a key as the
// table declares the column: a name of its own, or the one column that differs
// from it in letter case alone. A constraint of a table the document does not
// declare keeps its names, and so does a part of a ClickHouse Nested column.
func TestParse_AKeyOverADeclaredColumn_HappyPath(t *testing.T) {
	c := qt.New(t)

	db, err := yamlschema.Parse(c.Context(), yamlext.None(), []byte(`
tables:
  users:
    primary_key: [ID, note]
    columns:
      id: {type: INTEGER}
      Note: {type: TEXT}
      note: {type: TEXT}
      n: {type: "Nested(k String)"}
    constraints:
      u: {type: UNIQUE, columns: "Note , Id"}
      parts: {type: UNIQUE, columns: [n.k]}
  events:
    primary_key: [USER_ID]
    columns:
      User: {name: user_id, type: INTEGER}
    constraints:
      fk: {type: FOREIGN KEY, columns: [USER_ID], foreign_table: users, foreign_columns: [id]}
constraints:
  elsewhere: {type: UNIQUE, table: other, columns: [nosuch]}
`))

	c.Assert(err, qt.IsNil)
	c.Assert(columnLists(db), qt.DeepEquals, map[string][]string{
		"primary key of users":  {"id", "note"},
		"columns of u":          {"Note", "id"},
		"columns of parts":      {"n.k"},
		"primary key of events": {"user_id"},
		"columns of fk":         {"user_id"},
		"foreign columns of fk": {"id"},
		"columns of elsewhere":  {"nosuch"},
	})
}
