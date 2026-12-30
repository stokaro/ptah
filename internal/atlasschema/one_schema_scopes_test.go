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
	"ptah.run/dialect/mssql/mssqlproperty"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/feature/pgextension"
	"ptah.run/feature/synonym"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/schemacompare"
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

// sqlServerStage is a desired state read from a SQL Server login whose default
// schema is b. The read names the schema on each object, where a PostgreSQL
// read of one schema does not, and one table is of another schema.
func sqlServerStage() atlassource.State {
	return atlassource.State{
		Kind: atlassource.KindDatabase, DB: &catalog.Database{}, DefaultSchema: "b",
		Schema: &schemamodel.Database{
			Schemas:  []schemamodel.Schema{{Name: "b"}},
			Tables:   []schemamodel.Table{{Name: "users", Schema: "b"}, {Name: "log", Schema: "audit"}},
			Views:    []schemamodel.View{{Name: "b.v", Body: "SELECT id FROM b.users"}},
			Indexes:  []schemamodel.Index{{Name: "ix", TableName: "b.users"}},
			Triggers: []schemamodel.Trigger{{Name: "tr", Table: "b.users"}},
			Grants:   []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "b.users"}},
		},
	}
}

// objectsNamed is each object of a desired state that names a schema, by the
// name it is planned under.
func objectsNamed(state atlassource.State) []string {
	var names []string
	for _, table := range state.Schema.Tables {
		names = append(names, "table "+table.QualifiedName())
	}
	for _, view := range state.Schema.Views {
		names = append(names, "view "+view.Name+": "+view.Body)
	}
	for _, index := range state.Schema.Indexes {
		names = append(names, "index on "+index.TableName)
	}
	for _, trigger := range state.Schema.Triggers {
		names = append(names, "trigger on "+trigger.Table)
	}
	for _, grant := range state.Schema.Grants {
		names = append(names, "grant on "+grant.OnTable)
	}
	return names
}

// TestPlaceInCurrentScope_RenamesObjectsThatNameTheirSchema compares two
// logins of SQL Server whose default schemas differ. Left in b, the desired
// table b.users is created in the target beside a.users, which the plan then
// drops with its rows. The text of a view keeps the name it was written with.
func TestPlaceInCurrentScope_RenamesObjectsThatNameTheirSchema(t *testing.T) {
	c := qt.New(t)
	current := catalog.ServerInfo{Dialect: platform.SQLServer, URL: "sqlserver://prod@localhost?database=prod", Schema: "a"}

	got, err := atlasschema.PlaceInCurrentScope(current, sqlServerStage())

	c.Assert(err, qt.IsNil)
	c.Assert(got.Schema.Schemas, qt.DeepEquals, []schemamodel.Schema{{Name: "a"}})
	c.Assert(objectsNamed(got), qt.DeepEquals, []string{
		"table a.users", "table audit.log", "view a.v: SELECT id FROM b.users", "index on a.users", "trigger on a.users", "grant on a.users",
	})
}

// TestPlaceInCurrentScope_NamesTheSchemaTheRunNamed leaves a desired state read
// at the schemas `--schemas` names where it is, and names the schema on what
// the read left unqualified. Renamed to the schema of the target's URL, the
// orders of b stand for a.orders, and a plan of two equal databases drops
// b.orders.
func TestPlaceInCurrentScope_NamesTheSchemaTheRunNamed(t *testing.T) {
	c := qt.New(t)
	desired := atlassource.State{
		Kind: atlassource.KindDatabase, DB: &catalog.Database{}, DefaultSchema: "b", AtRequestedSchemas: true,
		Schema: &schemamodel.Database{
			Schemas: []schemamodel.Schema{{Name: "a"}, {Name: "b"}},
			Tables:  []schemamodel.Table{{Name: "orders"}, {Name: "users", Schema: "a"}},
			Views:   []schemamodel.View{{Name: "v", Body: "SELECT 1"}},
			Indexes: []schemamodel.Index{{Name: "ix", TableName: "orders"}},
		},
	}

	got, err := atlasschema.PlaceInCurrentScope(pinned("a"), desired)

	c.Assert(err, qt.IsNil)
	c.Assert(got.Schema.Schemas, qt.DeepEquals, []schemamodel.Schema{{Name: "a"}, {Name: "b"}})
	c.Assert(objectsNamed(got), qt.DeepEquals, []string{"table b.orders", "table a.users", "view b.v: SELECT 1", "index on b.orders"})
}

// TestPlaceInCurrentScope_FeaturesThatNameASchema reads a synonym, an extended
// property and a security policy of schema stage in schema prod, with the
// target and the table each names itself. Renamed in the identity alone, the
// synonym is planned as one of stage, or refused as an object whose identity
// and definition disagree.
func TestPlaceInCurrentScope_FeaturesThatNameASchema(t *testing.T) {
	c := qt.New(t)
	objects := func(schema string) schemaext.Objects {
		table := mssqlschema.ObjectName{Schema: schema, Name: "orders"}
		return must.Must(schemaext.NewObjects(
			synonym.DesiredObject(synonym.DesiredSynonym{Synonym: synonym.Synonym{Schema: schema, Name: "o", Target: schema + ".orders"}}),
			mssqlproperty.DesiredObject(mssqlproperty.DesiredProperty{Property: mssqlproperty.Property{Schema: schema, Table: "orders", Name: "team", Value: "x"}}),
			schemaext.Object{Ref: mssqlschema.SecurityPolicyRef(schema, "p"), Value: &mssqlschema.DesiredSecurityPolicy{Predicates: []mssqlschema.Predicate{{
				Type: mssqlschema.Filter, Function: mssqlschema.ObjectName{Schema: schema, Name: "f"}, Arguments: []string{"[tenant]"}, Table: table,
			}}}},
		))
	}
	desired := atlassource.State{
		Kind: atlassource.KindDatabase, DB: &catalog.Database{}, DefaultSchema: "stage",
		Schema: &schemamodel.Database{Schemas: []schemamodel.Schema{{Name: "stage"}}, FeatureObjects: objects("stage")},
	}

	got, err := atlasschema.PlaceInCurrentScope(catalog.ServerInfo{Dialect: platform.SQLServer, Schema: "prod"}, desired)

	c.Assert(err, qt.IsNil)
	c.Assert(must.Must(got.Schema.FeatureObjects.All()), qt.DeepEquals, must.Must(objects("prod").All()))
	c.Assert(must.Must(desired.Schema.FeatureObjects.All()), qt.DeepEquals, must.Must(objects("stage").All()))
}

// TestPlaceInCurrentScope_LeavesOutWhatEveryDatabaseHasOnPublic reads public in
// the schema prod. USAGE for PUBLIC and the comment come with each new database,
// and what somebody granted beside them moves with the schema.
func TestPlaceInCurrentScope_LeavesOutWhatEveryDatabaseHasOnPublic(t *testing.T) {
	c := qt.New(t)
	desired := atlassource.State{
		Kind: atlassource.KindDatabase, DB: &catalog.Database{}, DefaultSchema: "public",
		Schema: &schemamodel.Database{
			Schemas: []schemamodel.Schema{{Name: "public", Comment: "standard public schema"}},
			Grants: []schemamodel.Grant{
				{Role: "PUBLIC", OnSchema: "public", Privileges: []string{"USAGE"}},
				{Role: "PUBLIC", OnSchema: "public", Privileges: []string{"CREATE", "USAGE"}},
				{Role: "app", OnSchema: "public", Privileges: []string{"USAGE"}},
			},
		},
	}

	got, err := atlasschema.PlaceInCurrentScope(catalog.ServerInfo{Dialect: platform.Postgres, Schema: "prod", URL: "postgres://localhost/db?search_path=prod"}, desired)

	c.Assert(err, qt.IsNil)
	c.Assert(got.PlacedIn, qt.Equals, "prod")
	c.Assert(got.Schema.Schemas, qt.DeepEquals, []schemamodel.Schema{{Name: "prod"}})
	c.Assert(got.Schema.Grants, qt.DeepEquals, []schemamodel.Grant{
		{Role: "PUBLIC", OnSchema: "prod", Privileges: []string{"CREATE"}},
		{Role: "app", OnSchema: "prod", Privileges: []string{"USAGE"}},
	})
	c.Assert(desired.Schema.Grants, qt.HasLen, 3)
}

// TestWithCurrentPlacement keeps an installed extension in the schema the target
// has it in and the rights a new database gives PUBLIC on public, and creates an
// extension the target lacks in the scope of the run.
func TestWithCurrentPlacement(t *testing.T) {
	c := qt.New(t)
	extension := func(name, schema string) schemaext.Object {
		return must.Must(pgextension.DesiredObject(pgextension.Ref(name), pgextension.DesiredExtension{Schema: schema}))
	}
	installed := func(name string) schemaext.Object {
		return must.Must(pgextension.ObservedObject(pgextension.Ref(name), pgextension.ObservedExtension{Schema: "ext", Version: "1.8"}))
	}
	desired := &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(extension("hstore", "public"), extension("ltree", "third"), extension("citext", "public")))}
	current := &catalog.Database{
		FeatureObjects: must.Must(schemaext.NewObjects(installed("hstore"), installed("ltree"))),
		Grants: []catalog.Grant{
			{Role: "PUBLIC", ObjectType: "SCHEMA", ObjectName: "public", Privilege: "USAGE"},
			{Role: "app", ObjectType: "SCHEMA", ObjectName: "public", Privilege: "USAGE"},
		},
	}

	got, err := schemacompare.WithCurrentPlacement(desired, current, "public", platform.Postgres)
	c.Assert(err, qt.IsNil)
	kept, err := schemacompare.WithCurrentPlacement(desired, current, "", platform.Postgres)
	c.Assert(err, qt.IsNil)

	c.Assert(must.Must(got.FeatureObjects.All()), qt.DeepEquals,
		must.Must(must.Must(schemaext.NewObjects(extension("hstore", "ext"), extension("ltree", "ext"), extension("citext", "public"))).All()))
	c.Assert(got.Grants, qt.DeepEquals, []schemamodel.Grant{{Role: "PUBLIC", OnSchema: "public", Privileges: []string{"USAGE"}}})
	c.Assert(kept, qt.Equals, desired)
}

// Two databases may install one extension in different schemas. Its columns
// must use the installation that stays on the target. An unrelated type of
// the same name still belongs to the schema the source named.
func TestWithCurrentPlacement_ExtensionColumnTypes(t *testing.T) {
	for _, test := range []struct{ name, extension, source, target, column, want string }{
		{"another schema", "hstore", "x", "public", "x.hstore", "public.hstore"},
		{"default schema", "hstore", "public", "ext", "hstore", "ext.hstore"},
		{"member with a modifier", "vector", "x", "My Ext", "x.halfvec(32)[]", `"My Ext".halfvec(32)[]`},
		{"namesake", "hstore", "x", "public", "app.hstore", "app.hstore"},
		{"bare namesake", "hstore", "x", "ext", "hstore", "hstore"},
		{"unrelated column", "hstore", "x", "public", "x.mood", "x.mood"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := &schemamodel.Database{
				FeatureObjects: must.Must(schemaext.NewObjects(installedIn(test.extension, test.source))),
				Fields:         []schemamodel.Field{{Type: test.column}},
			}
			held := must.Must(pgextension.ObservedObject(pgextension.Ref(test.extension), pgextension.ObservedExtension{Schema: test.target, Version: "1.8"}))
			current := &catalog.Database{FeatureObjects: must.Must(schemaext.NewObjects(held))}

			got, err := schemacompare.WithCurrentPlacement(desired, current, "public", platform.Postgres)

			c.Assert(err, qt.IsNil)
			c.Assert(got.Fields[0].Type, qt.Equals, test.want)
			c.Assert(desired.Fields[0].Type, qt.Equals, test.column)
		})
	}
}

func TestPlaceInCurrentScope_GrantTargets(t *testing.T) {
	for _, dialect := range []string{platform.MySQL, platform.MariaDB, platform.ClickHouse, platform.Postgres} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			current := pinned("app_a")
			current.Dialect = dialect
			desired := atlassource.State{
				Kind: atlassource.KindDatabase, DB: &catalog.Database{}, DefaultSchema: "app_b",
				Schema: &schemamodel.Database{Grants: []schemamodel.Grant{
					{Role: "reader", OnTable: "app_b.t", Privileges: []string{"SELECT"}},
					{Role: "reader", OnSchema: "app_b", Privileges: []string{"USAGE"}},
					{Role: "reader", OnTable: "audit.t", Privileges: []string{"SELECT"}},
				}},
			}
			got, err := atlasschema.PlaceInCurrentScope(current, desired)
			c.Assert(err, qt.IsNil)
			c.Assert(got.Schema.Grants, qt.DeepEquals, []schemamodel.Grant{
				{Role: "reader", OnTable: "app_a.t", Privileges: []string{"SELECT"}},
				{Role: "reader", OnSchema: "app_a", Privileges: []string{"USAGE"}},
				{Role: "reader", OnTable: "audit.t", Privileges: []string{"SELECT"}},
			})
			c.Assert(desired.Schema.Grants[0].OnTable, qt.Equals, "app_b.t")
		})
	}
}
