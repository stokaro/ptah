package declaredenum_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/declaredenum"
	"ptah.run/internal/definedtypetest"
)

// declared are enums as each source describes one: a read and an HCL document
// give the schema a field of its own, and a SQL file leaves it in the name.
var declared = []schemamodel.Enum{
	{Name: "mood", Values: []string{"calm"}},
	{Name: "Role", Values: []string{"USER"}},
	{Schema: "app", Name: "status", Values: []string{"on"}},
	{Name: "app.kind", Values: []string{"k"}},
	{Schema: "app", Name: "money", Values: []string{"lo"}},
}

// TestEnums_Named resolves a column's type in every spelling a source writes.
func TestEnums_Named(t *testing.T) {
	tests := []struct {
		name  string
		field schemamodel.Field
		want  string
	}{
		{name: "the declared name", field: schemamodel.Field{Type: "mood"}, want: "mood"},
		{name: "the declared name in its letter case", field: schemamodel.Field{Type: "Role"}, want: "Role"},
		{name: "quotes", field: schemamodel.Field{Type: `"Role"`}, want: "Role"},
		{name: "an array", field: schemamodel.Field{Type: `"Role"[]`}, want: "Role"},
		{name: "a schema", field: schemamodel.Field{Type: "app.status"}, want: "status"},
		{name: "a schema left in the name", field: schemamodel.Field{Type: "app.kind[3]"}, want: "app.kind"},
		{name: "a schema an enum does not state", field: schemamodel.Field{Type: "public.mood"}, want: "mood"},
		{name: "an enum named as a built-in type, by its schema", field: schemamodel.Field{Type: "app.money"}, want: "money"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			enum := declaredenum.Of(declared).Named(test.field)

			c.Assert(enum, qt.IsNotNil)
			c.Assert(enum.Name, qt.Equals, test.want)
		})
	}
}

// TestEnums_NamedAnswersNilForAnotherType is the control.
func TestEnums_NamedAnswersNilForAnotherType(t *testing.T) {
	tests := []struct {
		name  string
		field schemamodel.Field
	}{
		{name: "a built-in type", field: schemamodel.Field{Type: "text"}},
		{name: "a built-in type an enum is named as", field: schemamodel.Field{Type: "money"}},
		{name: "SQL text in another letter case", field: schemamodel.Field{Type: "Role", TypeRawSQL: true}},
		{name: "another schema", field: schemamodel.Field{Type: "other.status"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(declaredenum.Of(declared).Named(test.field), qt.IsNil)
		})
	}
}

// TestNameColumns names the enum of a column by its declaration and leaves the
// schema it was given as it was.
func TestNameColumns(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{Enums: declared, Fields: []schemamodel.Field{
		{Type: `"Role"`}, {Type: `"Role"[]`}, {Type: "app.status"}, {Type: "app.money"}, {Type: "text"},
	}}

	named := declaredenum.NameColumns(database)

	types := make([]string, 0, len(named.Fields))
	for _, field := range named.Fields {
		types = append(types, field.Type)
	}
	c.Assert(types, qt.DeepEquals, []string{"Role", "Role[]", "status", "app.money", "text"})
	c.Assert(database.Fields[0].Type, qt.Equals, `"Role"`)
}

// TestUsed finds the enums each kind of object names.
func TestUsed(t *testing.T) {
	database := func(edit func(*schemamodel.Database)) *schemamodel.Database {
		db := &schemamodel.Database{}
		edit(db)
		return db
	}
	tests := []struct {
		name string
		db   *schemamodel.Database
		want []bool
	}{
		{name: "nothing", db: &schemamodel.Database{}, want: []bool{false, false, false, false, false}},
		{name: "columns", db: database(func(db *schemamodel.Database) {
			db.Fields = []schemamodel.Field{{Type: "public.mood[]"}, {Type: `"Role"`}}
		}), want: []bool{true, true, false, false, false}},
		{name: "a routine's argument and its result", db: database(func(db *schemamodel.Database) {
			db.Functions = []schemamodel.Function{{Name: "f", Parameters: "a int, b app.status", Returns: "SETOF mood"}}
		}), want: []bool{true, false, true, false, false}},
		{name: "a domain", db: database(func(db *schemamodel.Database) {
			db.FeatureObjects = must.Must(schemaext.NewObjects(definedtypetest.Object(objectidentity.KindDomain, "", "d", "app.kind")))
		}), want: []bool{false, false, false, true, false}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(declaredenum.Used(declared, test.db), qt.DeepEquals, test.want)
		})
	}
}

// TestUsedByCatalog finds the same for a read, whose columns name a type by
// its catalog name and whose routines spell it.
func TestUsedByCatalog(t *testing.T) {
	c := qt.New(t)
	enums := []catalog.Enum{{Name: "mood"}, {Name: "Role"}, {Schema: "app", Name: "status"}, {Name: "lone"}, {Name: "unused"}}
	database := &catalog.Database{
		Tables: []catalog.Table{{Name: "t", Columns: []catalog.Column{
			{Name: "a", DataType: "ARRAY", UDTName: "_mood"}, {Name: "b", DataType: "USER-DEFINED", UDTName: "Role"},
		}}},
		Functions:      []catalog.Function{{Name: "f", Parameters: "x app.status", Returns: "integer"}},
		FeatureObjects: must.Must(schemaext.NewObjects(definedtypetest.Object(objectidentity.KindDomain, "", "d", "lone"))),
	}

	c.Assert(declaredenum.UsedByCatalog(enums, database), qt.DeepEquals, []bool{true, true, true, true, false})
}

// TestUsedByCatalog_TellsNamesakesApart pins which of two enums of one name a
// read column has. The read leaves out the schema of the connection's own.
func TestUsedByCatalog_TellsNamesakesApart(t *testing.T) {
	tests := []struct {
		name         string
		enums        []catalog.Enum
		columnSchema string
		want         []bool
	}{
		{name: "both named with their schemas", enums: []catalog.Enum{{Schema: "a", Name: "mood"}, {Schema: "b", Name: "mood"}}, columnSchema: "b", want: []bool{false, true}},
		{name: "the connection's own enum", enums: []catalog.Enum{{Schema: "a", Name: "mood"}, {Name: "mood"}}, columnSchema: "b", want: []bool{false, true}},
		{name: "beside the connection's own enum", enums: []catalog.Enum{{Schema: "a", Name: "mood"}, {Name: "mood"}}, columnSchema: "a", want: []bool{true, false}},
		{name: "an enum no read schema holds", enums: []catalog.Enum{{Schema: "a", Name: "mood"}}, columnSchema: "b", want: []bool{false}},
		{name: "a column that states no schema", enums: []catalog.Enum{{Schema: "a", Name: "mood"}}, want: []bool{true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := &catalog.Database{Tables: []catalog.Table{{Name: "t", Columns: []catalog.Column{
				{Name: "m", DataType: "USER-DEFINED", UDTName: "mood", UDTSchema: test.columnSchema},
			}}}}

			c.Assert(declaredenum.UsedByCatalog(test.enums, database), qt.DeepEquals, test.want)
		})
	}
}
