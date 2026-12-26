package schemaprep_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/feature/pgtype"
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

// TestWithoutSchema_ColumnType holds which type names lose the schema, and
// that nothing else of the name changes: the server folds a name without
// quotes, so app."Amount" and app.Amount are two types. One with the name of a
// built-in type means the built-in type without the schema.
func TestWithoutSchema_ColumnType(t *testing.T) {
	for _, test := range []struct{ written, want string }{
		{written: "app.mood", want: "mood"},
		{written: "app.mood[]", want: "mood[]"},
		{written: `app."My Mood"`, want: `"My Mood"`},
		{written: `app."Amount"`, want: `"Amount"`},
		{written: `"app"."Amount"[]`, want: `"Amount"[]`},
		{written: `app."Amount"[3][]`, want: `"Amount"[3][]`},
		{written: `app."a.b"`, want: `"a.b"`},
		{written: "app.Amount", want: "Amount"},
		{written: "app.citext(3)", want: "citext(3)"},
		{written: "other.mood", want: "other.mood"},
		{written: "mood", want: "mood"},
		{written: "numeric(10,2)", want: "numeric(10,2)"},
		{written: "app.money", want: "app.money"},
		{written: "app.money[]", want: "app.money[]"},
		{written: `app."money"`, want: `app."money"`},
		{written: `app."Money"`, want: `"Money"`},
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

// TestWithoutSchema_SignaturesAndDefinitions holds the types that a routine
// and another type name. The type each one names is created without a schema,
// so a name that keeps it finds no type in another schema.
func TestWithoutSchema_SignaturesAndDefinitions(t *testing.T) {
	c := qt.New(t)
	builder := objectidentity.NewBuilder(identifier.ForDialect(platform.Postgres))
	object := func(name string, value schemaext.Value) schemaext.Object {
		return must.Must(pgtype.DesiredObject(builder.SchemaScopedParts(objectidentity.Kind(value.Kind()), "app", name), value))
	}
	database := &schemamodel.Database{
		Functions: []schemamodel.Function{{
			Name:       "app.norm",
			Parameters: `app app.mood, "app.x" app."Amount"[] DEFAULT '{}', y other.mood, z app.money`,
			Returns:    `TABLE(a app."Amount", b integer)`,
		}},
		FeatureObjects: must.Must(schemaext.NewObjects(
			object("addr", &pgtype.DesiredComposite{Attributes: []pgtype.Attribute{
				{Name: "app.m", Type: `app."Amount"[]`}, {Name: "n", Type: "other.mood"}, {Name: "o", Type: "integer"},
			}}),
			object("Amount", &pgtype.DesiredDomain{
				BaseType: `app."Base"`, Checks: []pgtype.DomainCheck{{Expression: "app.positive(VALUE)"}},
			}),
			object("span", &pgtype.DesiredRange{
				Subtype: "app.base", SubtypeOpClass: "app.base_ops", SubtypeDiff: "app.base_diff",
			}),
		)),
	}

	bare, err := schemaprep.WithoutSchema(database, "app", platform.Postgres)

	c.Assert(err, qt.IsNil)
	c.Assert(bare.Functions, qt.DeepEquals, []schemamodel.Function{{
		Name:       "norm",
		Parameters: `app mood, "app.x" "Amount"[] DEFAULT '{}', y other.mood, z app.money`,
		Returns:    `TABLE(a "Amount", b integer)`,
	}})
	c.Assert(objectNamed(c, bare.FeatureObjects, "addr").Value, qt.DeepEquals, schemaext.Value(&pgtype.DesiredComposite{Attributes: []pgtype.Attribute{
		{Name: "app.m", Type: `"Amount"[]`}, {Name: "n", Type: "other.mood"}, {Name: "o", Type: "integer"},
	}}))
	c.Assert(objectNamed(c, bare.FeatureObjects, "Amount").Value, qt.DeepEquals, schemaext.Value(&pgtype.DesiredDomain{
		BaseType: `"Base"`, Checks: []pgtype.DomainCheck{{Expression: "app.positive(VALUE)"}},
	}))
	c.Assert(objectNamed(c, bare.FeatureObjects, "span").Value, qt.DeepEquals, schemaext.Value(&pgtype.DesiredRange{
		Subtype: "base", SubtypeOpClass: "base_ops", SubtypeDiff: "base_diff",
	}))
	kept := objectNamed(c, database.FeatureObjects, "Amount").Value
	c.Assert(kept.(*pgtype.DesiredDomain).BaseType, qt.Equals, `app."Base"`)
}

// TestWithoutSchema_ATypeNamedLikeABuiltInOne keeps the schema of such a type
// where it is declared as in its references. Without it the enum app.money
// would be created as money, and each column of it would be a pg_catalog.money.
func TestWithoutSchema_ATypeNamedLikeABuiltInOne(t *testing.T) {
	c := qt.New(t)
	domain := definedtypetest.Object(objectidentity.KindDomain, "app", "name", "text")
	database := &schemamodel.Database{
		Tables:         []schemamodel.Table{{StructName: "T", Name: "money", Schema: "app"}},
		Enums:          []schemamodel.Enum{{Name: "money", Schema: "app"}, {Name: "app.text"}, {Name: "app.Mood"}},
		Fields:         []schemamodel.Field{{Type: "money"}, {Type: "app.text"}, {Type: "app.Mood"}, {Type: "app.name"}},
		Grants:         []schemamodel.Grant{{OnObject: "app.money"}, {OnObject: "app.mood"}, {OnTable: "app.money"}},
		FeatureObjects: must.Must(schemaext.NewObjects(domain)),
	}

	bare, err := schemaprep.WithoutSchema(database, "app", platform.Postgres)

	c.Assert(err, qt.IsNil)
	c.Assert(bare.Tables, qt.DeepEquals, []schemamodel.Table{{StructName: "T", Name: "money"}})
	c.Assert(bare.Enums, qt.DeepEquals, []schemamodel.Enum{{Name: "money", Schema: "app"}, {Name: "app.text"}, {Name: "Mood"}})
	c.Assert(bare.Fields, qt.DeepEquals, []schemamodel.Field{{Type: "money"}, {Type: "app.text"}, {Type: "Mood"}, {Type: "app.name"}})
	c.Assert(bare.Grants, qt.DeepEquals, []schemamodel.Grant{{OnObject: "app.money"}, {OnObject: "mood"}, {OnTable: "money"}})
	c.Assert(definedNamed(c, bare.FeatureObjects, "name").Schema.Authored(), qt.Equals, "app")
}

// objectNamed is the one object of objects named name.
func objectNamed(c *qt.C, objects schemaext.Objects, name string) schemaext.Object {
	c.Helper()
	all, err := objects.All()
	c.Assert(err, qt.IsNil)
	all = slices.DeleteFunc(all, func(object schemaext.Object) bool { return object.Ref.Name.Source != name })
	c.Assert(all, qt.HasLen, 1)
	return all[0]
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
