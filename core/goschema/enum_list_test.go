package goschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
)

// A field's enum= list and the values= list of //ptah:schema:enum declare the
// same enum from the same text. An empty item, such as the one a doubled comma
// leaves, declares nothing in either.
func TestParseEnumLists_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		list string
		want []string
	}{
		{name: "an empty item between two values", list: "a,,b", want: []string{"a", "b"}},
		{name: "a blank item", list: "a, ,b", want: []string{"a", "b"}},
		{name: "a trailing comma", list: "a,b,", want: []string{"a", "b"}},
		{name: "spaces around items", list: " a , b ", want: []string{"a", "b"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			source := `package fixture

//ptah:schema:enum name="mood" values="` + test.list + `"
type Mood struct{}

//ptah:schema:table name="t"
type T struct {
	//ptah:schema:field name="id" type="INTEGER" primary="true"
	ID int
	//ptah:schema:field name="n" type="ENUM" enum="` + test.list + `"
	N string
}
`
			db := parseStringAsGoFile(c, source)

			c.Assert(enumValues(db, "mood"), qt.DeepEquals, test.want)
			c.Assert(enumValues(db, "enum_t_n"), qt.DeepEquals, test.want)
		})
	}
}

// enumValues returns the values of the named enum, or nil when the database
// declares none by that name.
func enumValues(db schemamodel.Database, name string) []string {
	for _, enum := range db.Enums {
		if enum.Name == name {
			return enum.Values
		}
	}
	return nil
}
