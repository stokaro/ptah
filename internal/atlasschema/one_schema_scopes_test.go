package atlasschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/feature/pgextension"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
)

// stageScope is a desired state read from a database at schema stage: its
// table is read unqualified, and the schema's own entry, the grants on it, the
// default privileges in it and the extension installed in it name stage. The
// objects named audit belong to another schema.
func stageScope() atlassource.State {
	return atlassource.State{
		Kind:          atlassource.KindDatabase,
		DB:            &catalog.Database{},
		DefaultSchema: "stage",
		Schema: &schemamodel.Database{
			Schemas:       []schemamodel.Schema{{Name: "stage", Comment: "the application"}},
			Tables:        []schemamodel.Table{{Name: "users", StructName: "users"}},
			Grants:        []schemamodel.Grant{{Role: "app", Privileges: []string{"USAGE"}, OnSchema: "stage"}, {Role: "app", Privileges: []string{"SELECT"}, OnTable: "users"}},
			RevokedGrants: []schemamodel.Grant{{Role: "guest", Privileges: []string{"CREATE"}, OnSchema: "stage"}},
			DeniedGrants:  []schemamodel.Grant{{Role: "guest", Privileges: []string{"USAGE"}, OnSchema: "stage"}},
			FeatureObjects: must.Must(schemaext.NewObjects(
				tablesReadableBy("stage"), tablesReadableBy("audit"), installedIn("citext", "stage"), installedIn("pg_trgm", "audit"),
			)),
			FeatureCoverage: must.Must(schemaext.NewCoverage(schemaext.Desired,
				[]schemaext.KindCoverage{must.Must(pgdefaultprivilege.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)).KindRecords()[0]},
				[]schemaext.SubjectCoverage{{
					Kind: pgdefaultprivilege.DefaultPrivilegeKind, Subject: tablesReadableBy("stage").Ref,
					Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "an unread privilege"},
				}},
			)),
		},
	}
}

// pinned is a connection whose URL selects schema.
func pinned(schema string) catalog.ServerInfo {
	return catalog.ServerInfo{Dialect: platform.Postgres, URL: "postgres://localhost/prod?search_path=" + schema, Schema: schema}
}

// tablesReadableBy is a default privilege on the tables of schema.
func tablesReadableBy(schema string) schemaext.Object {
	ref := must.Must(pgdefaultprivilege.Ref(
		pgdefaultprivilege.Identity{Grantor: "owner", Schema: schema, ObjectType: "TABLES", Grantee: "app"},
		identifier.ForDialect(platform.Postgres),
	))
	return must.Must(pgdefaultprivilege.DesiredObject(ref, pgdefaultprivilege.Desired{Privileges: []pgdefaultprivilege.Grant{{Privilege: "SELECT"}}}))
}

// installedIn is a declared extension installed in schema.
func installedIn(name, schema string) schemaext.Object {
	return must.Must(pgextension.DesiredObject(pgextension.Ref(name), pgextension.DesiredExtension{Schema: schema}))
}

// schemasNamed collects every schema name a desired state carries.
func schemasNamed(state atlassource.State) []string {
	var names []string
	for _, schema := range state.Schema.Schemas {
		names = append(names, "schema "+schema.Name+" "+schema.Comment)
	}
	for _, table := range state.Schema.Tables {
		names = append(names, "table "+table.QualifiedName())
	}
	for _, grant := range state.Schema.Grants {
		names = append(names, "grant "+grant.OnSchema+grant.OnTable)
	}
	for _, grant := range state.Schema.RevokedGrants {
		names = append(names, "revoked "+grant.OnSchema)
	}
	for _, grant := range state.Schema.DeniedGrants {
		names = append(names, "denied "+grant.OnSchema)
	}
	extensions := state.Schema.FeatureObjects.Select(func(ref objectidentity.ID) bool { return pgextension.ValidateRef(ref) == nil })
	for _, object := range must.Must(extensions.All()) {
		names = append(names, "extension in "+object.Value.(schemaext.SchemaPlacement).PlacementSchema(object.Ref))
	}
	privileges := state.Schema.FeatureObjects.Select(func(ref objectidentity.ID) bool { return pgextension.ValidateRef(ref) != nil })
	for _, ref := range privileges.Refs() {
		names = append(names, "default privilege in "+must.Must(pgdefaultprivilege.IdentityOf(ref)).Schema)
	}
	for _, record := range state.Schema.FeatureCoverage.SubjectRecords() {
		names = append(names, "coverage of "+must.Must(pgdefaultprivilege.IdentityOf(record.Subject)).Schema)
	}
	return names
}

// TestPlaceInCurrentScope_HappyPath compares a target read at one schema with
// a desired state read at another. The two schemas are the same schema of two
// databases, so every name of the desired one becomes the target's, and an
// object of a third schema keeps its own.
func TestPlaceInCurrentScope_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired := stageScope()

	got, err := atlasschema.PlaceInCurrentScope(pinned("prod"), desired)

	c.Assert(err, qt.IsNil)
	c.Assert(schemasNamed(got), qt.DeepEquals, []string{
		"schema prod the application", "table users", "grant prod", "grant users", "revoked prod", "denied prod",
		"extension in prod", "extension in audit", "default privilege in audit", "default privilege in prod", "coverage of prod",
	})
	c.Assert(schemasNamed(desired), qt.DeepEquals, schemasNamed(stageScope()))
}

// TestPlaceInCurrentScope_LeavesOtherStates holds the states whose names are
// objects of the comparison: a target or a desired state read across its
// realm names every schema it holds, a server holds one schema per database,
// a document names what its author wrote, and two reads at one schema name the
// same one.
func TestPlaceInCurrentScope_LeavesOtherStates(t *testing.T) {
	scoped := pinned("prod")
	tests := []struct {
		name    string
		current catalog.ServerInfo
		realm   bool
		server  bool
		kind    atlassource.Kind
		read    *catalog.Database
	}{
		{name: "a target read across the realm", current: catalog.ServerInfo{Dialect: platform.Postgres, URL: "postgres://localhost/prod", Schema: "public"}, read: &catalog.Database{}},
		{name: "a target read as a server", current: catalog.ServerInfo{Dialect: platform.MySQL, WholeServer: true}, read: &catalog.Database{}},
		{name: "a desired state read across the realm", current: scoped, realm: true, read: &catalog.Database{}},
		{name: "a desired state read as a server", current: scoped, server: true, read: &catalog.Database{}},
		{name: "a document", current: scoped, kind: atlassource.KindLocalFile},
		{name: "the same schema", current: pinned("stage"), read: &catalog.Database{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := stageScope()
			desired.RealmScoped, desired.WholeServer, desired.Kind, desired.DB = test.realm, test.server, test.kind, test.read

			got, err := atlasschema.PlaceInCurrentScope(test.current, desired)

			c.Assert(err, qt.IsNil)
			c.Assert(schemasNamed(got), qt.DeepEquals, schemasNamed(stageScope()))
		})
	}
}
