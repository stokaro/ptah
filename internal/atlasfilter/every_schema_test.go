package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgextension"
	"ptah.run/internal/atlasfilter"
)

// everySchema is the selector `schema.mode { schemas = false }` stands for.
const everySchema = "*[type=schema]"

// schemaObjectsRead is one object of each kind a schema holds, read into
// schema, and what belongs to the whole server or database: a role, a
// membership and a database grant.
func schemaObjectsRead(schema string, listed ...catalog.Schema) *catalog.Database {
	return &catalog.Database{
		Schemas:   listed,
		Tables:    []catalog.Table{{Schema: schema, Name: "users", Columns: []catalog.Column{{Name: "id"}}}},
		Enums:     []catalog.Enum{{Schema: schema, Name: "mood"}},
		Views:     []catalog.View{{Schema: schema, Name: "v"}},
		MatViews:  []catalog.MaterializedView{{Schema: schema, Name: "mv"}},
		Functions: []catalog.Function{{Schema: schema, Name: "f"}},
		Sequences: []catalog.Sequence{{Schema: schema, Name: "s"}},
		Triggers:  []catalog.Trigger{{Schema: schema, Table: "users", Name: "tg"}},
		Indexes:   []catalog.Index{{Schema: schema, TableName: "users", Name: "users_id"}},
		FeatureObjects: must.Must(schemaext.NewObjects(
			must.Must(pgextension.ObservedObject(pgextension.Ref("citext"), pgextension.ObservedExtension{Schema: schema})),
		)),
		Roles:           []catalog.Role{{Name: "app"}},
		RoleMemberships: []catalog.RoleMembership{{Role: "app", Member: "deploy"}},
		Grants: []catalog.Grant{
			{Role: "app", Privilege: "SELECT", ObjectType: "TABLE", Schema: schema, ObjectName: "users"},
			{Role: "app", Privilege: "CONNECT", ObjectType: "DATABASE"},
		},
	}
}

// TestExcludeDatabaseReport_EverySchema leaves out everything a schema holds,
// however the read names the schema: a realm read lists it, a read of one MySQL
// database or of a SQLite file names none, and one may name a schema it does
// not list. What is in no schema stays.
func TestExcludeDatabaseReport_EverySchema(t *testing.T) {
	tests := []struct {
		name          string
		read          *catalog.Database
		defaultSchema string
	}{
		{name: "a listed schema", read: schemaObjectsRead("app", catalog.Schema{Name: "app"}), defaultSchema: "public"},
		{name: "a schema the read does not list", read: schemaObjectsRead("app"), defaultSchema: "public"},
		{name: "the default schema", read: schemaObjectsRead(""), defaultSchema: "public"},
		{name: "no schema", read: schemaObjectsRead("")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, report, err := atlasfilter.ExcludeDatabaseReport(ownerSelections(), test.read, []string{everySchema}, test.defaultSchema)

			c.Assert(err, qt.IsNil)
			c.Assert(report.Unmatched, qt.HasLen, 0)
			c.Assert(got.Schemas, qt.HasLen, 0)
			c.Assert(got.Tables, qt.HasLen, 0)
			c.Assert(got.Enums, qt.HasLen, 0)
			c.Assert(got.Views, qt.HasLen, 0)
			c.Assert(got.MatViews, qt.HasLen, 0)
			c.Assert(got.Functions, qt.HasLen, 0)
			c.Assert(got.Sequences, qt.HasLen, 0)
			c.Assert(got.Triggers, qt.HasLen, 0)
			c.Assert(got.Indexes, qt.HasLen, 0)
			c.Assert(got.FeatureObjects.Len(), qt.Equals, 0)
			c.Assert(got.Roles, qt.DeepEquals, []catalog.Role{{Name: "app"}})
			c.Assert(got.RoleMemberships, qt.HasLen, 1)
			c.Assert(got.Grants, qt.DeepEquals, []catalog.Grant{{Role: "app", Privilege: "CONNECT", ObjectType: "DATABASE"}})
		})
	}
}

// TestExcludeGeneratedReport_EverySchema is the declared side of the same
// selection. A table can be in a schema no block declares, and an object with
// no schema is in the default one.
func TestExcludeGeneratedReport_EverySchema(t *testing.T) {
	c := qt.New(t)
	declared := &schemamodel.Database{
		Schemas:   []schemamodel.Schema{{Name: "listed"}},
		Tables:    []schemamodel.Table{{StructName: "User", Name: "users"}, {StructName: "Order", Schema: "app", Name: "orders"}},
		Fields:    []schemamodel.Field{{StructName: "User", Name: "id"}, {StructName: "Order", Name: "id"}},
		Enums:     []schemamodel.Enum{{Name: "mood"}, {Name: "app.color"}},
		Views:     []schemamodel.View{{Name: "v"}, {Name: "app.w"}},
		Functions: []schemamodel.Function{{Name: "f"}},
		Sequences: []schemamodel.Sequence{{Name: "s"}},
		Roles:     []schemamodel.Role{{Name: "app"}},
		Grants: []schemamodel.Grant{
			{Role: "app", Privileges: []string{"SELECT"}, OnTable: "users"},
			{Role: "app", Privileges: []string{"USAGE"}, OnSchema: "app"},
			{Role: "app", Privileges: []string{"CONNECT"}, OnDatabase: true},
		},
	}

	got, report, err := atlasfilter.ExcludeGeneratedReport(ownerSelections(), declared, []string{everySchema}, "public")

	c.Assert(err, qt.IsNil)
	c.Assert(report.Unmatched, qt.HasLen, 0)
	c.Assert(got.Schemas, qt.HasLen, 0)
	c.Assert(got.Tables, qt.HasLen, 0)
	c.Assert(got.Fields, qt.HasLen, 0)
	c.Assert(got.Enums, qt.HasLen, 0)
	c.Assert(got.Views, qt.HasLen, 0)
	c.Assert(got.Functions, qt.HasLen, 0)
	c.Assert(got.Sequences, qt.HasLen, 0)
	c.Assert(got.Roles, qt.DeepEquals, []schemamodel.Role{{Name: "app"}})
	c.Assert(got.Grants, qt.DeepEquals, []schemamodel.Grant{{Role: "app", Privileges: []string{"CONNECT"}, OnDatabase: true}})
}

// TestExcludeDatabaseReport_EverySchemaTakesTheDefaultPrivilegesInOne leaves
// the default privileges in a schema out with it, whether the read lists the
// schema or not.
func TestExcludeDatabaseReport_EverySchemaTakesTheDefaultPrivilegesInOne(t *testing.T) {
	c := qt.New(t)
	read := defaultPrivilegeDatabaseFixture()
	read.Schemas = nil

	got, _, err := atlasfilter.ExcludeDatabaseReport(ownerSelections(), read, []string{everySchema}, "public")

	c.Assert(err, qt.IsNil)
	c.Assert(defaultPrivilegeTypes(got.FeatureObjects), qt.HasLen, 0)
}

// TestScopeResources_EverySchema leaves every object of a cleanup out, also
// one whose engine has no schema to name.
func TestScopeResources_EverySchema(t *testing.T) {
	c := qt.New(t)
	resources := []atlasfilter.Resource{
		{Types: []string{"table"}, Schema: "app", Name: "t"},
		{Types: []string{"table"}, Name: "u"},
		{Types: []string{"collation"}, Schema: "app", Name: "c"},
	}
	scope := atlasfilter.Scope{Selections: ownerSelections(), Exclude: []string{everySchema}}

	got, err := atlasfilter.ScopeResources(resources, scope)
	c.Assert(err, qt.IsNil)
	unmatched, err := atlasfilter.UnmatchedResourceExcludes(nil, scope)
	c.Assert(err, qt.IsNil)

	c.Assert(got, qt.DeepEquals, []bool{false, false, false})
	c.Assert(unmatched, qt.HasLen, 0)
}
