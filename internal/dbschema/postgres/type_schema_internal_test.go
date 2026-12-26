package postgres

// White-box testing required: spellTypesOutsideTheRead acts on the columns and
// the types a schema read has gathered, and nothing exported shows it apart
// from that whole read, which a fake server would have to answer statement by
// statement.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

func TestSpellTypesOutsideTheRead(t *testing.T) {
	tests := []struct {
		name   string
		enums  []catalog.Enum
		column catalog.Column
		want   string
	}{
		{
			name:   "the read holds the type",
			enums:  []catalog.Enum{{Name: "mood"}, {Schema: "b", Name: "mood"}},
			column: catalog.Column{DataType: "USER-DEFINED", UDTName: "mood", UDTSchema: "b"},
		},
		{
			name:   "the read holds the type, in the connection's schema",
			enums:  []catalog.Enum{{Name: "mood"}},
			column: catalog.Column{DataType: "USER-DEFINED", UDTName: "mood", UDTSchema: "a"},
		},
		{
			name:   "the read holds no type of the name",
			column: catalog.Column{DataType: "USER-DEFINED", UDTName: "citext", UDTSchema: "public"},
		},
		{
			name:   "a column of a built-in type",
			enums:  []catalog.Enum{{Name: "text"}},
			column: catalog.Column{DataType: "text", UDTName: "text", UDTSchema: "pg_catalog"},
		},
		{
			name:   "the read holds a namesake in the connection's schema",
			enums:  []catalog.Enum{{Name: "mood"}},
			column: catalog.Column{DataType: "USER-DEFINED", UDTName: "mood", UDTSchema: "b"},
			want:   "b.mood",
		},
		{
			name:   "the read holds a namesake in another schema",
			enums:  []catalog.Enum{{Schema: "c", Name: "Mood"}},
			column: catalog.Column{DataType: "USER-DEFINED", UDTName: "Mood", UDTSchema: "b"},
			want:   `b."Mood"`,
		},
		{
			name:  "an array of a type whose namesake the read holds",
			enums: []catalog.Enum{{Schema: "c", Name: "mood"}},
			column: catalog.Column{
				DataType: "ARRAY", UDTName: "_mood", UDTSchema: "a", FormattedType: "mood[]",
			},
			want: "a.mood[]",
		},
		{
			name:  "a domain whose namesake the read holds",
			enums: []catalog.Enum{{Schema: "c", Name: "d"}},
			column: catalog.Column{
				DataType: "integer", UDTName: "int4", UDTSchema: "pg_catalog",
				DomainSchema: "a", DomainName: "d", FormattedType: "d",
			},
			want: "a.d",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			reader := NewPostgreSQLWireReaderWithCapabilities(nil, "a", platform.Postgres, capability.Postgres16())
			database := &catalog.Database{
				Enums:  test.enums,
				Tables: []catalog.Table{{Name: "t", Columns: []catalog.Column{test.column}}},
			}

			reader.spellTypesOutsideTheRead(database)

			c.Assert(database.Tables[0].Columns[0].FormattedType, qt.Equals, test.want)
		})
	}
}
