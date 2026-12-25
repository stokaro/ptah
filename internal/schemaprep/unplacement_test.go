package schemaprep_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/internal/definedtypetest"
	"ptah.run/internal/schemaprep"
)

// TestWithoutSchema_UndoesPlacement takes off the schema that
// [schemaprep.PlaceUnqualified] placed every kind of name in. The names of
// the other schema stay.
func TestWithoutSchema_UndoesPlacement(t *testing.T) {
	c := qt.New(t)
	placed := must.Must(schemaprep.PlaceUnqualified(unplacedDatabase(), "app", platform.Postgres))

	bare, err := schemaprep.WithoutSchema(placed, "app", platform.Postgres)

	c.Assert(err, qt.IsNil)
	got, want := *bare, unplacedDatabase()
	c.Assert(definedNamed(c, got.FeatureObjects, "amount"), qt.DeepEquals, definedNamed(c, want.FeatureObjects, "amount"))
	c.Assert(definedNamed(c, got.FeatureObjects, "code"), qt.DeepEquals, definedNamed(c, want.FeatureObjects, "code"))
	got.FeatureObjects, want.FeatureObjects = schemaext.Objects{}, schemaext.Objects{}
	c.Assert(&got, qt.DeepEquals, want)
	c.Assert(definedNamed(c, placed.FeatureObjects, "amount").Schema.Defaulted, qt.IsFalse)
	c.Assert(placed.Tables[0].Schema, qt.Equals, "app")
}

// TestWithoutSchema_Names holds the spellings that a placement does not
// write, and an HCL document or a server does.
func TestWithoutSchema_Names(t *testing.T) {
	c := qt.New(t)
	member := must.Must(schemaext.NewFacets(&pgtable.DesiredPartitionMember{PartitionMember: pgtable.PartitionMember{
		ParentSchema: "my app", Parent: "events", Bound: "FOR VALUES FROM (1) TO (2)",
	}}))
	database := &schemamodel.Database{
		Tables:       []schemamodel.Table{{Name: "events_1", Schema: "my app", Facets: member}},
		Sequences:    []schemamodel.Sequence{{Name: "s", Schema: "my app"}},
		Enums:        []schemamodel.Enum{{Name: "mood", Schema: "my app"}},
		Views:        []schemamodel.View{{Name: `my app."a.b"`}},
		ManagedData:  []schemamodel.ManagedData{{Table: "events_1", Schema: "my app"}},
		Grants:       []schemamodel.Grant{{OnRoutine: "my app.touch(integer)"}, {OnObject: "my app.mood"}, {OnSchema: "my app"}},
		Dependencies: map[string][]string{"my app.events_1": {"my app.events"}},
	}

	bare, err := schemaprep.WithoutSchema(database, "my app", platform.Postgres)

	c.Assert(err, qt.IsNil)
	c.Assert(bare.Tables[0].Schema, qt.Equals, "")
	c.Assert(partitionParents(c, bare.Tables), qt.DeepEquals, []string{".events"})
	c.Assert(partitionParents(c, database.Tables), qt.DeepEquals, []string{"my app.events"})
	c.Assert(bare.Sequences, qt.DeepEquals, []schemamodel.Sequence{{Name: "s"}})
	c.Assert(bare.Enums, qt.DeepEquals, []schemamodel.Enum{{Name: "mood"}})
	c.Assert(bare.Views, qt.DeepEquals, []schemamodel.View{{Name: `"a.b"`}})
	c.Assert(bare.ManagedData, qt.DeepEquals, []schemamodel.ManagedData{{Table: "events_1"}})
	c.Assert(bare.Grants, qt.DeepEquals, []schemamodel.Grant{{OnRoutine: "touch(integer)"}, {OnObject: "mood"}, {OnSchema: "my app"}})
	c.Assert(bare.Dependencies, qt.DeepEquals, map[string][]string{"events_1": {"events"}})
}

// TestWithoutSchema_ColumnType holds which type names lose the schema. One
// with the name of a built-in type means the built-in type without it.
func TestWithoutSchema_ColumnType(t *testing.T) {
	for _, test := range []struct{ written, want string }{
		{written: "app.mood", want: "mood"},
		{written: "app.mood[]", want: "mood[]"},
		{written: `app."My Mood"`, want: "My Mood"},
		{written: "other.mood", want: "other.mood"},
		{written: "mood", want: "mood"},
		{written: "numeric(10,2)", want: "numeric(10,2)"},
		{written: "app.money", want: "app.money"},
		{written: "app.money[]", want: "app.money[]"},
	} {
		t.Run(test.written, func(t *testing.T) {
			c := qt.New(t)
			database := &schemamodel.Database{Fields: []schemamodel.Field{{Name: "a", Type: test.written}}}

			bare, err := schemaprep.WithoutSchema(database, "app", platform.Postgres)

			c.Assert(err, qt.IsNil)
			c.Assert(bare.Fields[0].Type, qt.Equals, test.want)
			c.Assert(database.Fields[0].Type, qt.Equals, test.written)
		})
	}
}

// TestWithoutSchema_NothingToTakeOff holds the inputs that come back as they
// are.
func TestWithoutSchema_NothingToTakeOff(t *testing.T) {
	for _, test := range []struct {
		name     string
		database *schemamodel.Database
		schema   string
	}{
		{name: "no schema", database: unplacedDatabase(), schema: " "},
		{name: "no database", schema: "app"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			bare, err := schemaprep.WithoutSchema(test.database, test.schema, platform.Postgres)
			c.Assert(err, qt.IsNil)
			c.Assert(bare, qt.Equals, test.database)
		})
	}
}

func TestWithoutSchema_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(
		definedtypetest.Object(objectidentity.KindDomain, "", "amount", "numeric"),
		definedtypetest.Object(objectidentity.KindDomain, "app", "amount", "numeric"),
	))}

	bare, err := schemaprep.WithoutSchema(database, "app", platform.Postgres)

	c.Assert(err, qt.ErrorMatches, `take schema "app" off the feature objects: .*`)
	c.Assert(bare, qt.IsNil)
}
