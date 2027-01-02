package builtin_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/goschema"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/yamlschema"
	"ptah.run/dialect/sqlite/sqlitetable"
	"ptah.run/engine"
	"ptah.run/engine/builtin"
	"ptah.run/feature/oratype"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/feature/pgextension"
	"ptah.run/feature/pgpolicy"
	"ptah.run/feature/pgpublication"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/sqlschema"
)

// extensionSources declare the same extension in each source format, read with
// the owners a runtime selects.
var extensionSources = []struct {
	name string
	read func(c *qt.C, runtime *engine.Runtime) (*schemamodel.Database, error)
}{
	{name: "Go", read: func(_ *qt.C, runtime *engine.Runtime) (*schemamodel.Database, error) {
		schema, err := goschema.ParseSource(runtime.Annotations(), "models.go",
			"package models\n\n//ptah:schema:extension name=\"pg_trgm\"\n//ptah:schema:table name=\"t\"\ntype T struct {\n\t//ptah:schema:field name=\"a\" type=\"TEXT\"\n\tA string\n}\n")
		return &schema, err
	}},
	{name: "SQL", read: func(c *qt.C, runtime *engine.Runtime) (*schemamodel.Database, error) {
		schema, _, err := sqlschema.ReadWith(c.Context(), []byte("CREATE EXTENSION pg_trgm;"), "postgres", nil, sqlschema.Options{Owners: runtime.SQL(), Relations: runtime})
		return &schema, err
	}},
	{name: "YAML", read: func(c *qt.C, runtime *engine.Runtime) (*schemamodel.Database, error) {
		return yamlschema.Parse(c.Context(), runtime.YAML(), []byte("extensions:\n  pg_trgm: {}\n"))
	}},
	{name: "HCL", read: func(c *qt.C, runtime *engine.Runtime) (*schemamodel.Database, error) {
		return atlashcl.ParseWithOptions(c.Context(), []byte("schema \"public\" {}\nextension \"pg_trgm\" {\n  schema = schema.public\n}\n"), "schema.hcl", atlashcl.Options{HCL: runtime.HCL()})
	}},
}

// A selected owner comes with its readers, its codecs and its services: what a
// source declares reaches the SQL, and survives the owner's codec.
func TestSelect_BringsAnOwnerWhole(t *testing.T) {
	runtime := must.Must(builtin.Select([]string{pgextension.Owner}))
	for _, source := range extensionSources {
		t.Run(source.name, func(t *testing.T) {
			c := qt.New(t)

			schema, err := source.read(c, runtime)
			c.Assert(err, qt.IsNil)
			rendered, err := runtime.RenderSchema(c.Context(), renderer.SchemaRequest{Target: "postgres", Schema: schema})
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(rendered.Statements, "\n"), qt.Contains, `CREATE EXTENSION "pg_trgm"`)
			_, err = runtime.Codecs().EncodeObjects(c.Context(), schemaext.Desired, schema.FeatureObjects)
			c.Assert(err, qt.IsNil)
		})
	}
}

// Without the owner, a Go source ignores its directive, as it ignores any it
// does not know, and every other source refuses the declaration.
func TestSelect_LeavesAnOwnerOut(t *testing.T) {
	runtime := must.Must(builtin.Select([]string{pgpolicy.Owner}))
	t.Run("Go", func(t *testing.T) {
		c := qt.New(t)
		schema, err := extensionSources[0].read(c, runtime)
		c.Assert(err, qt.IsNil)
		c.Assert(schema.FeatureObjects.Len(), qt.Equals, 0)
	})
	for _, source := range extensionSources[1:] {
		t.Run(source.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := source.read(c, runtime)
			c.Assert(err, qt.IsNotNil)
		})
	}
}

// Every bundled owner can be selected on its own, so none leans on another one
// that a caller would have to know about.
func TestSelect_EveryOwnerAlone(t *testing.T) {
	c := qt.New(t)
	_, err := builtin.Select([]string{"example.org/none"})
	c.Assert(err, qt.ErrorIs, engine.ErrInvalidRegistration)
	_, list, found := strings.Cut(err.Error(), "the bundled owners are ")
	c.Assert(found, qt.IsTrue)
	owners := strings.Split(list, ", ")
	c.Assert(len(owners) > 20, qt.IsTrue, qt.Commentf("%q", owners))
	for _, owner := range owners {
		t.Run(owner, func(t *testing.T) {
			c := qt.New(t)

			runtime, err := builtin.Select([]string{owner})

			c.Assert(err, qt.IsNil)
			_, err = runtime.ResolveTarget("postgres")
			c.Assert(err, qt.IsNil)
		})
	}
}

func TestSelect_NamesNoOwner(t *testing.T) {
	c := qt.New(t)

	runtime, err := builtin.Select(nil)

	c.Assert(err, qt.IsNil)
	rendered, err := runtime.RenderSchema(c.Context(), renderer.SchemaRequest{Target: "sqlite", Schema: &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}}, Fields: []schemamodel.Field{{StructName: "T", Name: "a", Type: "TEXT", Nullable: true}},
	}})
	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(rendered.Statements, "\n"), qt.Contains, `CREATE TABLE "t"`)
}

// The owner of a target is there with its target, so naming it changes nothing.
func TestSelect_AcceptsTheOwnerOfATarget(t *testing.T) {
	c := qt.New(t)

	runtime, err := builtin.Select([]string{sqlitetable.Owner, pgextension.Owner, pgextension.Owner})

	c.Assert(err, qt.IsNil)
	c.Assert(runtime.Codecs().Definitions(), qt.HasLen, len(must.Must(builtin.Select([]string{pgextension.Owner})).Codecs().Definitions()))
}

// A provider of the caller's own may stand in for a bundled owner that is left
// out, and not beside one that is selected.
func TestSelect_AdditionalProvider(t *testing.T) {
	own := engine.Provider{ID: pgextension.Owner, Codecs: pgextension.Codecs()}

	t.Run("in place of an owner", func(t *testing.T) {
		c := qt.New(t)
		_, err := builtin.Select([]string{pgpolicy.Owner}, own)
		c.Assert(err, qt.IsNil)
	})
	t.Run("beside it", func(t *testing.T) {
		c := qt.New(t)
		_, err := builtin.Select([]string{pgextension.Owner}, own)
		c.Assert(err, qt.ErrorIs, engine.ErrInvalidRegistration)
	})
}

// Codecs is the whole set an owner registers, so a provider built from it is
// complete.
func TestOwnerCodecs_RegisterAsTheyAre(t *testing.T) {
	for _, owner := range []struct {
		id     string
		codecs []schemaext.Codec
	}{
		{id: pgextension.Owner, codecs: pgextension.Codecs()},
		{id: pgpolicy.Owner, codecs: pgpolicy.Codecs()},
		{id: pgtype.Owner, codecs: pgtype.Codecs()},
		{id: pgpublication.Owner, codecs: pgpublication.Codecs()},
		{id: pgdefaultprivilege.Owner, codecs: pgdefaultprivilege.Codecs()},
		{id: oratype.Owner, codecs: oratype.Codecs()},
	} {
		t.Run(owner.id, func(t *testing.T) {
			c := qt.New(t)

			own, err := engine.New(engine.Provider{ID: owner.id, Codecs: owner.codecs})
			c.Assert(err, qt.IsNil)
			bundled, err := builtin.Select([]string{owner.id})
			c.Assert(err, qt.IsNil)
			bare, err := builtin.Select(nil)
			c.Assert(err, qt.IsNil)

			c.Assert(len(own.Codecs().Definitions())+len(bare.Codecs().Definitions()), qt.Equals, len(bundled.Codecs().Definitions()))
		})
	}
}
