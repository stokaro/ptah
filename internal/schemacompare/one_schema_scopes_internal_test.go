package schemacompare

// White-box testing required: which name the --to side of a diff keeps for its
// schema is decided on the states a live read produces, and the only exported
// path to it opens a database. TestSchemaDiffBetweenTwoSchemaScopesE2E drives
// that path under integration/; these name the decision without a server.
// [PlaceInCurrentScope] is the exported rule, and one_schema_scopes_test.go
// holds what it does to a schema's contents.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemastate"
)

// scopedRead is a side read from a database at schema, whose read holds
// schemas.
func scopedRead(schema string, schemas ...string) schemastate.State {
	desired := &schemamodel.Database{}
	for _, name := range schemas {
		desired.Schemas = append(desired.Schemas, schemamodel.Schema{Name: name})
	}
	return schemastate.State{Kind: schemastate.KindDatabase, DefaultSchema: schema, DB: &catalog.Database{}, Schema: desired}
}

// realmRead is a side read from a database across its realm.
func realmRead(schemas ...string) schemastate.State {
	state := scopedRead("public", schemas...)
	state.RealmScoped = true
	return state
}

// fileSide is a side read from a document declaring schemas.
func fileSide(schemas ...string) schemastate.State {
	state := scopedRead("", schemas...)
	state.Kind, state.DB = schemastate.KindLocalFile, nil
	return state
}

func TestPlaceToScope_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		from, to schemastate.State
		want     []string
	}{
		{
			name: "two scopes of one schema each",
			from: scopedRead("a", "a"), to: scopedRead("b", "b"),
			want: []string{"a"},
		},
		{
			name: "a scope whose read names another schema",
			from: scopedRead("a", "a"), to: scopedRead("b", "b", "extra"),
			want: []string{"a", "extra"},
		},
		{
			name: "one schema on both sides",
			from: scopedRead("a", "a"), to: scopedRead("a", "a"),
			want: []string{"a"},
		},
		{
			name: "a --from side read across the realm",
			from: realmRead("public", "a"), to: scopedRead("b", "b"),
			want: []string{"b"},
		},
		{
			name: "a --to side read across the realm",
			from: scopedRead("a", "a"), to: realmRead("public", "b"),
			want: []string{"public", "b"},
		},
		{
			name: "a --from document",
			from: fileSide("a"), to: scopedRead("b", "b"),
			want: []string{"b"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			held := test.to.Schema.Schemas

			got, err := placeToScope(test.from, test.to, platform.Postgres)

			c.Assert(err, qt.IsNil)
			var names []string
			for _, schema := range got.Schema.Schemas {
				names = append(names, schema.Name)
			}
			c.Assert(names, qt.DeepEquals, test.want)
			c.Assert(test.to.Schema.Schemas, qt.DeepEquals, held)
		})
	}
}
