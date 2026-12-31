package yamlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/yamlext"
	"ptah.run/core/yamlschema"
)

// TestParse_AKeyOverAnUnknownColumn_FailurePath holds keys that name a column
// their table does not declare. Each is refused with the line of the name:
// rendered, a primary key over one such name leaves the table without a key.
func TestParse_AKeyOverAnUnknownColumn_FailurePath(t *testing.T) {
	const columns = "    columns:\n      id: {type: INTEGER}\n      a: {type: TEXT}\n      b: {type: TEXT}\n"
	tests := []struct {
		name     string
		document string
		wantErr  string
	}{
		{
			name:     "a primary key over a name with a space",
			document: "tables:\n  t:\n    primary_key: [\"id \"]\n" + columns,
			wantErr:  `parse YAML schema: line 3: primary key: names column "id ", which table "t" does not declare`,
		},
		{
			name:     "a primary key over two names, each on a line of its own",
			document: "tables:\n  t:\n    schema: app\n    primary_key:\n      - a\n      - \"id \"\n" + columns,
			wantErr:  `parse YAML schema: line 6: primary key: names column "id ", which table "app.t" does not declare`,
		},
		{
			name:     "a primary key in one line",
			document: "tables:\n  t:\n    primary_key: id, nosuch\n" + columns,
			wantErr:  `parse YAML schema: line 3: primary key: names column "nosuch", which table "t" does not declare`,
		},
		{
			name:     "a primary key over an expression",
			document: "tables:\n  t:\n    primary_key: [\"lower(a)\"]\n" + columns,
			wantErr:  `parse YAML schema: line 3: primary key: names column "lower(a)", which table "t" does not declare`,
		},
		{
			name:     "a primary key of a table without columns",
			document: "tables:\n  t:\n    primary_key: [id]\n",
			wantErr:  `parse YAML schema: line 3: primary key: names column "id", which table "t" does not declare`,
		},
		{
			name:     "a UNIQUE of a table entry",
			document: "tables:\n  t:\n" + columns + "    constraints:\n      u: {type: UNIQUE, columns: [\"a \", b]}\n",
			wantErr:  `parse YAML schema: line 8: unique "u": names column "a ", which table "t" does not declare`,
		},
		{
			name:     "a PRIMARY KEY constraint",
			document: "tables:\n  t:\n" + columns + "    constraints:\n      p: {type: PRIMARY KEY, columns: [id, nosuch]}\n",
			wantErr:  `parse YAML schema: line 8: primary key "p": names column "nosuch", which table "t" does not declare`,
		},
		{
			name: "the columns of a foreign key",
			document: "tables:\n  t:\n    primary_key: [id]\n" + columns +
				"    constraints:\n      f: {type: FOREIGN KEY, columns: [\"a \"], foreign_table: t, foreign_columns: [id]}\n",
			wantErr: `parse YAML schema: line 9: foreign key "f": names column "a ", which table "t" does not declare`,
		},
		{
			name:     "a top-level constraint",
			document: "tables:\n  t:\n    schema: app\n" + columns + "constraints:\n  u:\n    type: UNIQUE\n    table: app.t\n    columns:\n      - nosuch\n",
			wantErr:  `parse YAML schema: line 13: unique "u": names column "nosuch", which table "app.t" does not declare`,
		},
		{
			name:     "a name that differs from two columns in case alone",
			document: "tables:\n  t:\n    primary_key: [id]\n    columns:\n      Id: {type: INTEGER}\n      ID: {type: INTEGER}\n",
			wantErr:  `parse YAML schema: line 3: primary key: names column "id", which table "t" does not declare`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := yamlschema.Parse(c.Context(), yamlext.None(), []byte(test.document))

			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Equals, test.wantErr)
			c.Assert(db, qt.IsNil)
		})
	}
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
