package tableidentity_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/tableidentity"
)

func TestCommonTableBindingPreservesOwnerQualifiedIdentity(t *testing.T) {
	for _, row := range []struct {
		name     string
		database objectidentity.Part
		path     objectidentity.Parts
	}{
		{"database", objectidentity.Part{Source: "tenant", Normalized: "tenant"}, objectidentity.Parts{}},
		{"path", objectidentity.Part{}, objectidentity.NewParts(objectidentity.Part{Source: "dir", Normalized: "dir"})},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			ref := objectidentity.ID{Kind: "example.org/owned", Database: row.database, Namespace: row.path,
				Parent: objectidentity.Part{Source: "Mixed", Normalized: "Mixed"}, Name: objectidentity.Part{Source: "child", Normalized: "child"}}
			bound := tableidentity.BindRef(ref, "postgres", identifier.ForDialect("postgres"))
			c.Assert(bound, qt.Equals, ref)
			ref.Database, ref.Namespace = objectidentity.Part{}, objectidentity.Parts{}
			bound = tableidentity.BindRef(ref, "postgres", identifier.ForDialect("postgres"))
			c.Assert(bound.Schema.Normalized, qt.Equals, "public")
		})
	}
}

// TestBindRef_ADefaultedSchemaIsTheConnections binds the domain d, whose schema
// its source left to a default, in a session on app. It is app.d, whichever
// default the source built it under, and a domain that names a schema stays in
// it.
func TestBindRef_ADefaultedSchemaIsTheConnections(t *testing.T) {
	session := identifier.ForDialect("postgres")
	session.DefaultSchema = "app"
	named := objectidentity.NewBuilder(session).TableParts("app", "d")
	named.Kind = "example.org/domain"
	for _, test := range []struct {
		name, schema string
		want         string
	}{
		{name: "left to the default", want: "app"},
		{name: "the default of the dialect, named", schema: "public", want: "public"},
		{name: "another schema", schema: "other", want: "other"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ref := objectidentity.NewBuilder(identifier.ForDialect("postgres")).TableParts(test.schema, "d")
			ref.Kind = "example.org/domain"

			bound := tableidentity.BindRef(ref, "postgres", session)

			c.Assert(bound.Schema.Normalized, qt.Equals, test.want)
			c.Assert(bound.Schema.Defaulted, qt.Equals, test.schema == "")
			c.Assert(bound.Key() == named.Key(), qt.Equals, test.want == "app")
		})
	}
}
