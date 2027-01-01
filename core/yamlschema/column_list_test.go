package yamlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/core/yamlext"
	"ptah.run/core/yamlschema"
)

// spacedColumnsDocument declares the columns " note" and "note", and "b " and
// "b", and names the first of each pair in the lists that refer to columns.
const spacedColumnsDocument = `
tables:
  users:
    primary_key: [" note", b]
    columns:
      " note": {type: TEXT}
      note: {type: TEXT}
      "b ": {type: TEXT}
      b: {type: TEXT}
    indexes:
      by_fields: {fields: [" note"], include: ["b "]}
      by_columns: {columns: [" note", b]}
    constraints:
      u: {type: UNIQUE, columns: [" note"]}
  events:
    columns:
      " note": {type: TEXT}
    constraints:
      fk: {type: FOREIGN KEY, columns: [" note"], foreign_table: users, foreign_columns: [" note"]}
`

// columnLists collects every list of db that refers to columns.
func columnLists(db *schemamodel.Database) map[string][]string {
	lists := make(map[string][]string)
	for _, table := range db.Tables {
		if len(table.PrimaryKey) > 0 {
			lists["primary key of "+table.Name] = table.PrimaryKey
		}
	}
	for _, index := range db.Indexes {
		lists["fields of "+index.Name] = index.Fields
		if len(index.IncludeColumns) > 0 {
			lists["include of "+index.Name] = index.IncludeColumns
		}
	}
	for _, constraint := range db.Constraints {
		lists["columns of "+constraint.Name] = constraint.Columns
		if len(constraint.ForeignColumns) > 0 {
			lists["foreign columns of "+constraint.Name] = constraint.ForeignColumns
		}
	}
	return lists
}

// TestParse_ASequenceOfColumnsKeepsItsBytes reads lists that name " note", a
// column beside "note". Trimmed, each would name the other column.
func TestParse_ASequenceOfColumnsKeepsItsBytes(t *testing.T) {
	c := qt.New(t)

	db, err := yamlschema.Parse(c.Context(), yamlext.None(), []byte(spacedColumnsDocument))

	c.Assert(err, qt.IsNil)
	c.Assert(columnLists(db), qt.DeepEquals, map[string][]string{
		"primary key of users":  {" note", "b"},
		"fields of by_fields":   {" note"},
		"include of by_fields":  {"b "},
		"fields of by_columns":  {" note", "b"},
		"columns of u":          {" note"},
		"columns of fk":         {" note"},
		"foreign columns of fk": {" note"},
	})
}

// TestParse_AOneLineListOfColumnsLosesItsSpaces reads the form "a, b", where
// the space after a comma is layout.
func TestParse_AOneLineListOfColumnsLosesItsSpaces(t *testing.T) {
	c := qt.New(t)

	db, err := yamlschema.Parse(c.Context(), yamlext.None(), []byte(`
tables:
  users:
    primary_key: "a , b"
    columns:
      a: {type: TEXT}
      b: {type: TEXT}
    indexes:
      i: {fields: " a, b ", include: "b"}
      j: {columns: "a, , b"}
    constraints:
      u: {type: UNIQUE, columns: "a, b"}
      fk: {type: FOREIGN KEY, columns: "a, b", foreign_table: users, foreign_columns: "a, b"}
`))

	c.Assert(err, qt.IsNil)
	c.Assert(columnLists(db), qt.DeepEquals, map[string][]string{
		"primary key of users":  {"a", "b"},
		"fields of i":           {"a", "b"},
		"include of i":          {"b"},
		"fields of j":           {"a", "b"},
		"columns of u":          {"a", "b"},
		"columns of fk":         {"a", "b"},
		"foreign columns of fk": {"a", "b"},
	})
}

// TestParse_AnEmptyIncludeColumn_FailurePath keeps the refusal of an include
// item that holds no name, in each form of the list.
func TestParse_AnEmptyIncludeColumn_FailurePath(t *testing.T) {
	for _, include := range []string{`"a,,b"`, `"a, "`, `[a, ""]`, `[a, " "]`} {
		t.Run(include, func(t *testing.T) {
			c := qt.New(t)

			db, err := yamlschema.Parse(c.Context(), yamlext.None(), []byte(
				"tables:\n  t:\n    columns:\n      a: {type: TEXT}\n      b: {type: TEXT}\n    indexes:\n      i: {fields: [a], include: "+include+"}\n"))

			c.Assert(err, qt.ErrorMatches, `.*index "i" names an empty include column`)
			c.Assert(db, qt.IsNil)
		})
	}
}
