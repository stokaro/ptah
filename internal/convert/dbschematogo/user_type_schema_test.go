package dbschematogo_test

import (
	"cmp"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/convert/dbschematogo"
)

// The catalog names the type of a column without its schema and reports the
// schema beside it. The name alone is enough where the read holds one type of
// that name. Beside a namesake it is not: a consumer that looks the name up
// finds whichever type comes first.
func TestConvertDBSchemaToGoSchema_NamesTheSchemaOfATypeWithANamesake(t *testing.T) {
	tests := []struct {
		name   string
		enums  []catalog.Enum
		column catalog.Column
		want   string
	}{
		{
			name:   "one enum of the name",
			enums:  []catalog.Enum{{Schema: "b", Name: "mood"}},
			column: catalog.Column{UDTName: "mood", UDTSchema: "b"},
			want:   "mood",
		},
		{
			name:   "one enum of the name, in the connection's schema",
			enums:  []catalog.Enum{{Name: "mood"}},
			column: catalog.Column{UDTName: "mood", UDTSchema: "public"},
			want:   "mood",
		},
		{
			name:   "no enum of the name, as for an extension's type",
			column: catalog.Column{UDTName: "citext", UDTSchema: "public"},
			want:   "citext",
		},
		{
			name:   "an enum in each of two schemas",
			enums:  []catalog.Enum{{Schema: "a", Name: "mood"}, {Schema: "b", Name: "mood"}},
			column: catalog.Column{UDTName: "mood", UDTSchema: "b"},
			want:   "b.mood",
		},
		{
			name:   "a namesake of the enum of the connection's schema",
			enums:  []catalog.Enum{{Schema: "a", Name: "mood"}, {Name: "mood"}},
			column: catalog.Column{UDTName: "mood", UDTSchema: "public"},
			want:   "public.mood",
		},
		{
			name:   "the one enum of the name is in another schema",
			enums:  []catalog.Enum{{Schema: "a", Name: "mood"}},
			column: catalog.Column{UDTName: "mood", UDTSchema: "b"},
			want:   "b.mood",
		},
		{
			name:   "a name the server has to quote",
			enums:  []catalog.Enum{{Schema: "a", Name: "Mood"}, {Schema: "b", Name: "Mood"}},
			column: catalog.Column{UDTName: "Mood", UDTSchema: "b"},
			want:   `b."Mood"`,
		},
		{
			name:   "a type the server spells with its schema",
			enums:  []catalog.Enum{{Schema: "a", Name: "mood"}, {Schema: "b", Name: "mood"}},
			column: catalog.Column{UDTName: "mood", UDTSchema: "b", FormattedType: "b.mood"},
			want:   "b.mood",
		},
		{
			name:   "a type the server spells with a modifier",
			enums:  []catalog.Enum{{Schema: "a", Name: "vector"}, {Schema: "b", Name: "vector"}},
			column: catalog.Column{UDTName: "vector", UDTSchema: "b", FormattedType: "vector(3)"},
			want:   "vector(3)",
		},
		{
			name:   "an array the server spells without the schema",
			enums:  []catalog.Enum{{Name: "mood"}, {Schema: "b", Name: "mood"}},
			column: catalog.Column{DataType: "ARRAY", UDTName: "_mood", UDTSchema: "a", FormattedType: "mood[]"},
			want:   "a.mood[]",
		},
		{
			name:   "an array of the one type of the name",
			enums:  []catalog.Enum{{Name: "mood"}},
			column: catalog.Column{DataType: "ARRAY", UDTName: "_mood", UDTSchema: "a", FormattedType: "mood[]"},
			want:   "mood[]",
		},
		{
			name:  "a domain the server spells without the schema",
			enums: []catalog.Enum{{Name: "d"}, {Schema: "b", Name: "d"}},
			column: catalog.Column{
				DataType: "integer", UDTName: "int4", UDTSchema: "pg_catalog",
				DomainSchema: "a", DomainName: "d", FormattedType: "d",
			},
			want: "a.d",
		},
		{
			name:   "a built-in type",
			enums:  []catalog.Enum{{Schema: "a", Name: "text"}, {Schema: "b", Name: "text"}},
			column: catalog.Column{DataType: "text", UDTName: "text", UDTSchema: "pg_catalog"},
			want:   "text",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			column := test.column
			column.Name, column.DataType = "m", cmp.Or(column.DataType, "USER-DEFINED")
			read := &catalog.Database{
				Enums:  test.enums,
				Tables: []catalog.Table{{Schema: "b", Name: "t", Columns: []catalog.Column{column}}},
			}

			converted, err := dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), read, platform.Postgres, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(converted.Fields, qt.HasLen, 1)
			c.Assert(converted.Fields[0].Type, qt.Equals, test.want)
		})
	}
}

// A composite type is a type a feature defines, and its namesake can be an
// enum, since the two share the names of their schema's types.
func TestConvertDBSchemaToGoSchema_NamesTheSchemaOfACompositeTypeWithANamesake(t *testing.T) {
	c := qt.New(t)
	read := &catalog.Database{
		Enums: []catalog.Enum{{Schema: "a", Name: "pair"}},
		FeatureObjects: must.Must(schemaext.NewObjects(schemaext.Object{
			Ref:   pgtype.Ref(pgtype.CompositeKind, "b", "pair"),
			Value: &pgtype.ObservedComposite{Attributes: []pgtype.Attribute{{Name: "l", Type: "integer"}}},
		})),
		Tables: []catalog.Table{{Schema: "b", Name: "t", Columns: []catalog.Column{
			{Name: "p", DataType: "USER-DEFINED", UDTName: "pair", UDTSchema: "b"},
		}}},
	}

	converted, err := dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), read, platform.Postgres, must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(converted.Fields, qt.HasLen, 1)
	c.Assert(converted.Fields[0].Type, qt.Equals, "b.pair")
}
