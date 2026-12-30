package atlasfilter_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgextension"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/atlasfilter"
)

func TestExcludeDatabase_RemovesTableAndDependentObjects(t *testing.T) {
	c := qt.New(t)
	schema := filterFixtureSchema()

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"auth.audit_log"})

	c.Assert(err, qt.IsNil)
	c.Assert(tableNames(got.Tables), qt.DeepEquals, []string{"auth.users"})
	c.Assert(indexNames(got.Indexes), qt.DeepEquals, []string{"users_email_key"})
	c.Assert(constraintNames(got.Constraints), qt.DeepEquals, []string{"users_email_key"})
	c.Assert(triggerNames(got.Triggers), qt.DeepEquals, []string{"users_updated_at"})
	c.Assert(policyNames(got.RLSPolicies), qt.DeepEquals, []string{"users_policy"})
	c.Assert(grantTargets(got.Grants), qt.DeepEquals, []string{"auth.users"})
	c.Assert(tableNames(schema.Tables), qt.DeepEquals, []string{"auth.users", "auth.audit_log"})
}

func TestExcludeDatabase_KeepsWhichRolesTheServerHas(t *testing.T) {
	c := qt.New(t)

	// An exclude pattern narrows what is described. It says nothing about
	// what the server has, and the comparator reads that separately: drop it
	// here and every cluster role outside the description looks absent again,
	// so applying a filtered schema plans CREATE ROLE for roles that exist.
	// See stokaro/ptah#1267.
	schema := filterFixtureSchema()
	schema.RolesOutOfScope = []catalog.Role{{Name: "other_tenants_role"}}
	schema.RolesOutOfScopeReason = "another tenant owns them"

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"auth.audit_log"})

	c.Assert(err, qt.IsNil)
	c.Assert(roleNames(got.RolesOutOfScope), qt.DeepEquals, []string{"other_tenants_role"})
	// The reason is the reader's, and the note that counts the roles prints it.
	c.Assert(got.RolesOutOfScopeReason, qt.Equals, "another tenant owns them")
}

// TestExcludeDatabase_KeepsWhichSchemasTheReadLeftOut keeps the schemas a
// one-schema read did not cover, which a diff reads to say whether it left a
// schema out.
func TestExcludeDatabase_KeepsWhichSchemasTheReadLeftOut(t *testing.T) {
	c := qt.New(t)
	schema := filterFixtureSchema()
	schema.SchemasOutOfScope = []string{"ops", "sales"}

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"auth.audit_log"})

	c.Assert(err, qt.IsNil)
	c.Assert(got.SchemasOutOfScope, qt.DeepEquals, []string{"ops", "sales"})
}

// TestExcludeDatabase_KeepsAPartialWideGrantRead keeps the mark of a
// read refused some of the grants wider than a table. Dropped, the filtered
// description says it knows every such grant, and a revoke on a table the plan
// creates is left out although a grant on the table's schema may keep the
// privilege.
func TestExcludeDatabase_KeepsAPartialWideGrantRead(t *testing.T) {
	c := qt.New(t)
	schema := filterFixtureSchema()
	schema.WideGrants = []catalog.WideGrant{{Role: "auditor", Privilege: "SELECT", Grant: "SELECT ANY TABLE"}}
	schema.WideGrantsPartial = true

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"auth.audit_log"})

	c.Assert(err, qt.IsNil)
	c.Assert(got.WideGrants, qt.DeepEquals, schema.WideGrants)
	c.Assert(got.WideGrantsPartial, qt.IsTrue)
}

// TestExcludeDatabase_KeepsSchemaGrantsInWideAccess keeps the mark of a read
// whose wide access states what the grants on a schema give each role.
// Dropped, a reach measured on the filtered description counts a MySQL grant
// on the database for every member of its role, where the server applies it
// only to the roles that hold no other row winning over it.
func TestExcludeDatabase_KeepsSchemaGrantsInWideAccess(t *testing.T) {
	c := qt.New(t)
	schema := filterFixtureSchema()
	schema.WideAccess = []catalog.WideAccess{{Role: "auditor", Subject: "auditor", Read: true, Schema: "auth"}}
	schema.SchemaGrantsInWideAccess = true

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"auth.audit_log"})

	c.Assert(err, qt.IsNil)
	c.Assert(got.WideAccess, qt.DeepEquals, schema.WideAccess)
	c.Assert(got.SchemaGrantsInWideAccess, qt.IsTrue)
}

// TestExcludeDatabase_KeepsThePrivilegesOnRoutines keeps what the read found
// granted on routines, and the mark of a read refused them. Dropped, a plan
// that replaces a routine the filter keeps grants nothing back after the
// DROP took every privilege on it.
func TestExcludeDatabase_KeepsThePrivilegesOnRoutines(t *testing.T) {
	c := qt.New(t)
	schema := filterFixtureSchema()
	schema.RoutinePrivileges = catalog.RoutinePrivileges{Refused: true, Grants: []catalog.RoutineGrant{
		{User: "svc", Host: "%", Schema: "auth", Name: "rt", Type: "PROCEDURE", Privileges: []string{"EXECUTE"}},
	}}

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"auth.audit_log"})

	c.Assert(err, qt.IsNil)
	c.Assert(got.RoutinePrivileges, qt.DeepEquals, schema.RoutinePrivileges)
}

// TestExcludeDatabase_KeepsTheDatabaseTheReadDescribes keeps the database a
// read of one database names. Dropped, a table named without its database is
// in no known database, and a grant on any database covers it, so a revoke
// beside a grant on another database is refused.
func TestExcludeDatabase_KeepsTheDatabaseTheReadDescribes(t *testing.T) {
	c := qt.New(t)
	schema := filterFixtureSchema()
	schema.CurrentDatabase = "app"

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"auth.audit_log"})

	c.Assert(err, qt.IsNil)
	c.Assert(got.CurrentDatabase, qt.Equals, "app")
}

// TestExcludeDatabase_HoldsOutOfScopeEveryViewAndTriggerItLeavesOut leaves out
// a whole table and a view. The table's columns are not held out of scope: a
// table out of scope is not changed, so nothing carries them. Its trigger and
// the view are, since either can name a table the plan writes anew, and the
// plan has to see them to keep that table's rename from breaking them.
func TestExcludeDatabase_HoldsOutOfScopeEveryViewAndTriggerItLeavesOut(t *testing.T) {
	c := qt.New(t)
	schema := filterFixtureSchema()
	schema.Views = []catalog.View{{Schema: "auth", Name: "user_emails", Body: "SELECT email FROM auth.users", Options: []string{"security_barrier=true"}}}

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"auth.audit_log", "auth.user_emails[type=view]"})

	c.Assert(err, qt.IsNil)
	got.OutOfScope.Views[0].Options[0] = "security_barrier=false"
	c.Assert(viewNames(got.Views), qt.HasLen, 0)
	c.Assert(viewNames(got.OutOfScope.Views), qt.DeepEquals, []string{"auth.user_emails"})
	c.Assert(triggerNames(got.OutOfScope.Triggers), qt.DeepEquals, []string{"audit_log_updated_at"})
	c.Assert(tableNames(got.OutOfScope.Tables), qt.HasLen, 0)
	c.Assert(schema.Views[0].Options, qt.DeepEquals, []string{"security_barrier=true"})
}

// TestExcludeDatabase_TypeSelectorRemovesOnlyIndexes removes the indexes of
// one table and the UNIQUE constraint whose index carries its name, which an
// index selector names as the community binary does. The table and the
// foreign key on the other table stay.
func TestExcludeDatabase_TypeSelectorRemovesOnlyIndexes(t *testing.T) {
	c := qt.New(t)
	schema := filterFixtureSchema()

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"auth.users.*[type=index]"})

	c.Assert(err, qt.IsNil)
	c.Assert(tableNames(got.Tables), qt.DeepEquals, []string{"auth.users", "auth.audit_log"})
	c.Assert(indexNames(got.Indexes), qt.DeepEquals, []string{"audit_log_created_at_idx"})
	c.Assert(constraintNames(got.Constraints), qt.DeepEquals, []string{"audit_log_user_fk"})
}

func TestExcludeDatabase_TableSubtypeSelector(t *testing.T) {
	c := qt.New(t)
	schema := &catalog.Database{
		Tables: []catalog.Table{
			{Schema: "public", Name: "users", Type: "TABLE"},
			{Schema: "public", Name: "users_archive", Type: "FOREIGN TABLE"},
		},
	}

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"public.*[type=foreign_table]"})

	c.Assert(err, qt.IsNil)
	c.Assert(tableNames(got.Tables), qt.DeepEquals, []string{"public.users"})
}

func TestExcludeDatabase_PreservesStructuralTableIdentity(t *testing.T) {
	c := qt.New(t)
	schema := &catalog.Database{
		Tables: []catalog.Table{
			{Name: "tenant.data"},
			{Schema: "tenant", Name: "data"},
		},
		Indexes: []catalog.Index{
			{Name: "literal_lookup", TableName: "tenant.data"},
			{Name: "qualified_lookup", Schema: "tenant", TableName: "data"},
		},
	}

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{`"tenant.data"`})

	c.Assert(err, qt.IsNil)
	c.Assert(got.Tables, qt.HasLen, 1)
	c.Assert(got.Tables[0].QualifiedName(), qt.Equals, "tenant.data")
	c.Assert(got.Indexes, qt.HasLen, 1)
	c.Assert(got.Indexes[0].Name, qt.Equals, "qualified_lookup")
	c.Assert(got.Indexes[0].Schema, qt.Equals, "tenant")
	c.Assert(got.Indexes[0].TableName, qt.Equals, "data")
}

func TestExcludeDatabase_ColumnFilterRemovesDependentObjects(t *testing.T) {
	c := qt.New(t)
	schema := filterFixtureSchema()

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"auth.users.email[type=column]"})

	c.Assert(err, qt.IsNil)
	c.Assert(columnNames(got.Tables[0].Columns), qt.DeepEquals, []string{"id"})
	c.Assert(indexNames(got.Indexes), qt.DeepEquals, []string{"audit_log_created_at_idx"})
	c.Assert(constraintNames(got.Constraints), qt.DeepEquals, []string{"audit_log_user_fk"})
}

func TestExcludeDatabase_ReferencedColumnFilterRemovesForeignKeys(t *testing.T) {
	c := qt.New(t)
	foreignTable := "users"
	foreignColumn := "email"
	schema := &catalog.Database{
		Tables: []catalog.Table{
			{
				Schema: "auth",
				Name:   "users",
				Columns: []catalog.Column{
					{Name: "id"},
					{Name: "email"},
				},
			},
			{
				Schema: "billing",
				Name:   "invoices",
				Columns: []catalog.Column{
					{Name: "id"},
					{Name: "user_email"},
				},
			},
		},
		Constraints: []catalog.Constraint{
			{
				Schema:        "billing",
				TableName:     "invoices",
				Name:          "invoices_user_email_fk",
				Type:          "FOREIGN KEY",
				ColumnNames:   []string{"user_email"},
				ForeignSchema: "auth",
				ForeignTable:  &foreignTable,
				ForeignColumn: &foreignColumn,
			},
		},
	}

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"auth.users.email[type=column]"})

	c.Assert(err, qt.IsNil)
	c.Assert(tableNames(got.Tables), qt.DeepEquals, []string{"auth.users", "billing.invoices"})
	c.Assert(columnNames(got.Tables[0].Columns), qt.DeepEquals, []string{"id"})
	c.Assert(constraintNames(got.Constraints), qt.DeepEquals, make([]string, 0))
}

func TestExcludeDatabase_CrossSchemaDependenciesStayIsolated(t *testing.T) {
	c := qt.New(t)
	schema := &catalog.Database{
		Tables: []catalog.Table{
			{Schema: "auth", Name: "users"},
			{Schema: "billing", Name: "users"},
		},
		Indexes: []catalog.Index{
			{Schema: "auth", TableName: "users", Name: "auth_users_email_idx", Columns: []string{"email"}},
			{Schema: "billing", TableName: "users", Name: "billing_users_email_idx", Columns: []string{"email"}},
		},
		Triggers: []catalog.Trigger{
			{Schema: "auth", Table: "users", Name: "auth_users_updated_at"},
			{Schema: "billing", Table: "users", Name: "billing_users_updated_at"},
		},
		Grants: []catalog.Grant{
			{ObjectType: "TABLE", Schema: "auth", ObjectName: "users"},
			{ObjectType: "TABLE", Schema: "billing", ObjectName: "users"},
		},
	}

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"auth.users"})

	c.Assert(err, qt.IsNil)
	c.Assert(tableNames(got.Tables), qt.DeepEquals, []string{"billing.users"})
	c.Assert(indexNames(got.Indexes), qt.DeepEquals, []string{"billing_users_email_idx"})
	c.Assert(triggerNames(got.Triggers), qt.DeepEquals, []string{"billing_users_updated_at"})
	c.Assert(grantTargets(got.Grants), qt.DeepEquals, []string{"billing.users"})
}

func TestExcludeDatabase_ViewFilterRemovesDependentGrants(t *testing.T) {
	c := qt.New(t)
	schema := &catalog.Database{
		Views: []catalog.View{
			{Schema: "public", Name: "active_users"},
		},
		Grants: []catalog.Grant{
			{ObjectType: "TABLE", Schema: "public", ObjectName: "active_users"},
		},
	}

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"public.active_users[type=view]"})

	c.Assert(err, qt.IsNil)
	c.Assert(viewNames(got.Views), qt.DeepEquals, make([]string, 0))
	c.Assert(grantTargets(got.Grants), qt.DeepEquals, make([]string, 0))
}

func TestExcludeDatabase_CommaSeparatedPatterns(t *testing.T) {
	c := qt.New(t)
	schema := filterFixtureSchema()

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"auth.users.email[type=column],auth.audit_log"})

	c.Assert(err, qt.IsNil)
	c.Assert(tableNames(got.Tables), qt.DeepEquals, []string{"auth.users"})
	c.Assert(columnNames(got.Tables[0].Columns), qt.DeepEquals, []string{"id"})
	c.Assert(indexNames(got.Indexes), qt.DeepEquals, make([]string, 0))
	c.Assert(constraintNames(got.Constraints), qt.DeepEquals, make([]string, 0))
}

func TestExcludeDatabase_RetainsUnfilteredObjectKinds(t *testing.T) {
	c := qt.New(t)
	schema := filterFixtureSchema()
	schema.Schemas = []catalog.Schema{{Name: "auth"}}
	schema.Sequences = []catalog.Sequence{{Schema: "auth", Name: "users_seq"}}
	for _, object := range []schemaext.Object{
		must.Must(pgtype.ObservedObject(pgtype.Ref(pgtype.DomainKind, "auth", "email"), &pgtype.ObservedDomain{BaseType: "text"})),
		must.Must(pgtype.ObservedObject(pgtype.Ref(pgtype.CompositeKind, "auth", "address"), &pgtype.ObservedComposite{Attributes: []pgtype.Attribute{{Name: "a", Type: "integer"}}})),
		must.Must(pgtype.ObservedObject(pgtype.Ref(pgtype.RangeKind, "auth", "floatrange"), &pgtype.ObservedRange{Subtype: "float8"})),
	} {
		schema.FeatureObjects = must.Must(schema.FeatureObjects.With(object))
	}

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"auth.audit_log"})

	c.Assert(err, qt.IsNil)
	c.Assert(got.Schemas, qt.HasLen, 1)
	c.Assert(got.Sequences, qt.HasLen, 1)
	c.Assert(kindNames(got.FeatureObjects, pgtype.DomainKind), qt.DeepEquals, []string{"auth.email"})
	c.Assert(kindNames(got.FeatureObjects, pgtype.CompositeKind), qt.DeepEquals, []string{"auth.address"})
	c.Assert(rangeNames(got.FeatureObjects), qt.DeepEquals, []string{"auth.floatrange"})
}

func TestExcludeGenerated_RemovesEnums(t *testing.T) {
	c := qt.New(t)
	schema := &schemamodel.Database{
		Enums: []schemamodel.Enum{
			{Name: "user_status", Values: []string{"active"}},
			{Name: "invoice_status", Values: []string{"open"}},
		},
	}

	got, err := atlasfilter.ExcludeGenerated(ownerSelections(), schema, []string{"user_status"})

	c.Assert(err, qt.IsNil)
	c.Assert(got.Enums, qt.HasLen, 1)
	c.Assert(got.Enums[0].Name, qt.Equals, "invoice_status")
}

func TestExcludeGenerated_EnumIdentityIncludesSchema(t *testing.T) {
	tests := []struct {
		name    string
		pattern string
		want    []schemamodel.Enum
	}{
		{
			name:    "explicit schema",
			pattern: "app.color",
			want: []schemamodel.Enum{
				{Schema: "public", Name: "color"},
				{Name: "legacy.state"},
			},
		},
		{
			name:    "legacy qualifier in name",
			pattern: "legacy.state",
			want: []schemamodel.Enum{
				{Schema: "app", Name: "color"},
				{Schema: "public", Name: "color"},
			},
		},
		{
			name:    "wrong schema",
			pattern: "other.color",
			want: []schemamodel.Enum{
				{Schema: "app", Name: "color"},
				{Schema: "public", Name: "color"},
				{Name: "legacy.state"},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := atlasfilter.ExcludeGeneratedWithDefaultSchema(ownerSelections(), &schemamodel.Database{
				Enums: []schemamodel.Enum{
					{Schema: "app", Name: "color"},
					{Schema: "public", Name: "color"},
					{Name: "legacy.state"},
				},
			}, []string{test.pattern}, "public")

			c.Assert(err, qt.IsNil)
			c.Assert(got.Enums, qt.DeepEquals, test.want)
		})
	}
}

func TestExcludeDatabase_InvalidGlob(t *testing.T) {
	c := qt.New(t)

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), filterFixtureSchema(), []string{"["})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, `invalid Atlas exclude glob "["`)
	c.Assert(got, qt.IsNil)
}

func TestExcludeDatabase_EmptyTypeSelector(t *testing.T) {
	c := qt.New(t)

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), filterFixtureSchema(), []string{"*[type=]"})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, `empty Atlas exclude type selector "type="`)
	c.Assert(got, qt.IsNil)
}

func TestExcludeDatabase_UnsupportedSelector(t *testing.T) {
	c := qt.New(t)

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), filterFixtureSchema(), []string{"auth.users[owner=app].version"})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, `unsupported Atlas exclude selector "owner=app"`)
	c.Assert(got, qt.IsNil)
}

func TestExcludeDatabase_ExtensionVersionFieldSelector(t *testing.T) {
	c := qt.New(t)
	schema := withReadExtensions(&catalog.Database{}, installed{schema: "public", name: "pg_trgm", version: "1.6"}, installed{schema: "public", name: "citext", version: "1.6"})

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"pg_trgm[type=extension].version"})

	c.Assert(err, qt.IsNil)
	c.Assert(extensionVersions(got), qt.DeepEquals, []string{"citext:1.6", "pg_trgm:"})
	c.Assert(extensionVersions(schema), qt.DeepEquals, []string{"citext:1.6", "pg_trgm:1.6"})
}

func TestExcludeDatabase_SchemaQualifiedExtensionVersionFieldSelector(t *testing.T) {
	c := qt.New(t)
	schema := withReadExtensions(&catalog.Database{}, installed{schema: "public", name: "pg_trgm", version: "1.6"}, installed{schema: "audit", name: "citext", version: "1.6"})

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), schema, []string{"public.*[type=extension].version"})

	c.Assert(err, qt.IsNil)
	c.Assert(extensionVersions(got), qt.DeepEquals, []string{"citext:1.6", "pg_trgm:"})
}

// TestExcludeGenerated_ExtensionVersionFieldSelector pins that the
// documented extension version field selector behaves identically on the
// generated-schema side, so apply/diff comparisons stay symmetric with
// inspection.
func TestExcludeGenerated_ExtensionVersionFieldSelector(t *testing.T) {
	c := qt.New(t)
	schema := withDeclaredExtensions(&schemamodel.Database{}, installed{name: "pg_trgm", version: "1.6"}, installed{name: "citext", version: "1.6"})

	got, err := atlasfilter.ExcludeGenerated(ownerSelections(), schema, []string{"pg_trgm[type=extension].version"})

	c.Assert(err, qt.IsNil)
	c.Assert(declaredExtensions(got), qt.DeepEquals, []string{".citext:1.6", ".pg_trgm:"})
}

func TestExcludeDatabase_UnsupportedFieldSelector(t *testing.T) {
	c := qt.New(t)

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(), filterFixtureSchema(), []string{"*[type=table].version"})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, `unsupported Atlas exclude field selector ".version"`)
	c.Assert(got, qt.IsNil)
}

// TestExcludeDatabase_NonFinalTypeSelectorRejected pins the fail-closed
// contract for selector placements Ptah does not evaluate: a type selector on
// a non-final pattern segment would be swallowed into the glob and silently
// match nothing, so it must be rejected before any database work.
func TestExcludeDatabase_NonFinalTypeSelectorRejected(t *testing.T) {
	c := qt.New(t)

	got, err := atlasfilter.ExcludeDatabase(ownerSelections(),
		filterFixtureSchema(),
		[]string{"public.*[type=table].c*[type=column]"},
	)

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains,
		`unsupported Atlas exclude selector "public.*[type=table].c*[type=column]": type selectors are supported on the final pattern segment only`)
	c.Assert(got, qt.IsNil)
}

func TestExcludeGenerated_RemovesTableAndDependentObjects(t *testing.T) {
	c := qt.New(t)
	schema := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "User", Schema: "auth", Name: "users", Engine: "InnoDB", PrimaryKey: []string{"id"}},
			{StructName: "AuditLog", Schema: "auth", Name: "audit_log"},
		},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "INTEGER"},
			{StructName: "User", Name: "email", Type: "TEXT"},
			{StructName: "AuditLog", Name: "id", Type: "INTEGER"},
			{StructName: "AuditLog", Name: "user_id", Type: "INTEGER", Foreign: "users(id)"},
		},
		Indexes: []schemamodel.Index{
			{StructName: "User", Name: "users_email_key", Fields: []string{"email"}},
			{StructName: "AuditLog", Name: "audit_log_user_idx", Fields: []string{"user_id"}},
		},
		Constraints: []schemamodel.Constraint{
			{StructName: "AuditLog", Name: "audit_log_user_fk", Type: "FOREIGN KEY", Columns: []string{"user_id"}, ForeignTable: "users", ForeignColumn: "id"},
		},
		Triggers: []schemamodel.Trigger{
			{StructName: "User", Table: "users", Name: "users_updated_at"},
			{StructName: "AuditLog", Table: "audit_log", Name: "audit_log_updated_at"},
		},
		Grants: []schemamodel.Grant{
			{Role: "app", Privileges: []string{"SELECT"}, OnTable: "auth.users"},
			{Role: "app", Privileges: []string{"SELECT"}, OnTable: "auth.audit_log"},
		},
	}

	got, err := atlasfilter.ExcludeGenerated(ownerSelections(), schema, []string{"auth.audit_log"})

	c.Assert(err, qt.IsNil)
	c.Assert(generatedTableNames(got.Tables), qt.DeepEquals, []string{"auth.users"})
	c.Assert(got.Tables[0].Engine, qt.Equals, "InnoDB")
	c.Assert(generatedFieldNames(got.Fields), qt.DeepEquals, []string{"User.id", "User.email"})
	c.Assert(generatedIndexNames(got.Indexes), qt.DeepEquals, []string{"users_email_key"})
	c.Assert(generatedConstraintNames(got.Constraints), qt.DeepEquals, make([]string, 0))
	c.Assert(generatedTriggerNames(got.Triggers), qt.DeepEquals, []string{"users_updated_at"})
	c.Assert(generatedGrantTargets(got.Grants), qt.DeepEquals, []string{"auth.users"})
	c.Assert(generatedTableNames(schema.Tables), qt.DeepEquals, []string{"auth.users", "auth.audit_log"})
}

func TestExcludeGenerated_ColumnFilterRemovesDependentObjects(t *testing.T) {
	c := qt.New(t)
	schema := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "User", Schema: "auth", Name: "users", PrimaryKey: []string{"id", "email"}},
		},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "INTEGER"},
			{StructName: "User", Name: "email", Type: "TEXT"},
		},
		Indexes: []schemamodel.Index{
			{StructName: "User", Name: "users_email_key", Fields: []string{"email"}},
		},
		Constraints: []schemamodel.Constraint{
			{StructName: "User", Name: "users_email_check", Type: "CHECK", Columns: []string{"email"}},
		},
	}

	got, err := atlasfilter.ExcludeGenerated(ownerSelections(), schema, []string{"auth.users.email[type=column]"})

	c.Assert(err, qt.IsNil)
	c.Assert(generatedFieldNames(got.Fields), qt.DeepEquals, []string{"User.id"})
	c.Assert(got.Tables[0].PrimaryKey, qt.HasLen, 0)
	c.Assert(generatedIndexNames(got.Indexes), qt.DeepEquals, make([]string, 0))
	c.Assert(generatedConstraintNames(got.Constraints), qt.DeepEquals, make([]string, 0))
}

func TestExcludeGenerated_ReferencedColumnFilterRemovesFieldForeignKey(t *testing.T) {
	c := qt.New(t)
	schema := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "User", Schema: "auth", Name: "users"},
			{StructName: "Invoice", Schema: "billing", Name: "invoices"},
		},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "INTEGER"},
			{StructName: "User", Name: "email", Type: "TEXT"},
			{StructName: "Invoice", Name: "id", Type: "INTEGER"},
			{StructName: "Invoice", Name: "user_email", Type: "TEXT", Foreign: "auth.users(email)"},
		},
	}

	got, err := atlasfilter.ExcludeGenerated(ownerSelections(), schema, []string{"auth.users.email[type=column]"})

	c.Assert(err, qt.IsNil)
	c.Assert(generatedFieldNames(got.Fields), qt.DeepEquals, []string{"User.id", "Invoice.id", "Invoice.user_email"})
	c.Assert(got.Fields[2].Foreign, qt.Equals, "")
}

func TestExcludeGenerated_PreservesSelfReferencingForeignKeyMetadata(t *testing.T) {
	c := qt.New(t)
	schema := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Node", Name: "nodes"},
			{StructName: "AuditLog", Name: "audit_log"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Node", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Node", Name: "parent_id", Type: "INTEGER", Foreign: "nodes(id)", ForeignKeyName: "nodes_parent_fk"},
			{StructName: "AuditLog", Name: "id", Type: "INTEGER", Primary: true},
		},
	}

	got, err := atlasfilter.ExcludeGenerated(ownerSelections(), schema, []string{"audit_log"})

	c.Assert(err, qt.IsNil)
	c.Assert(generatedTableNames(got.Tables), qt.DeepEquals, []string{"nodes"})
	c.Assert(got.SelfReferencingForeignKeys["nodes"], qt.HasLen, 1)
	c.Assert(got.SelfReferencingForeignKeys["nodes"][0].FieldName, qt.Equals, "parent_id")
	c.Assert(got.SelfReferencingForeignKeys["nodes"][0].ForeignKeyName, qt.Equals, "nodes_parent_fk")
}

func filterFixtureSchema() *catalog.Database {
	foreignTable := "users"
	return &catalog.Database{
		Tables: []catalog.Table{
			{
				Schema: "auth",
				Name:   "users",
				Columns: []catalog.Column{
					{Name: "id"},
					{Name: "email"},
				},
			},
			{
				Schema: "auth",
				Name:   "audit_log",
				Columns: []catalog.Column{
					{Name: "id"},
					{Name: "user_id"},
					{Name: "created_at"},
				},
			},
		},
		Indexes: []catalog.Index{
			{Schema: "auth", TableName: "users", Name: "users_email_key", Columns: []string{"email"}},
			{Schema: "auth", TableName: "audit_log", Name: "audit_log_created_at_idx", Columns: []string{"created_at"}},
		},
		Constraints: []catalog.Constraint{
			{Schema: "auth", TableName: "users", Name: "users_email_key", Type: "UNIQUE", ColumnNames: []string{"email"}},
			{Schema: "auth", TableName: "audit_log", Name: "audit_log_user_fk", Type: "FOREIGN KEY", ColumnNames: []string{"user_id"}, ForeignSchema: "auth", ForeignTable: &foreignTable},
		},
		Triggers: []catalog.Trigger{
			{Schema: "auth", Table: "users", Name: "users_updated_at"},
			{Schema: "auth", Table: "audit_log", Name: "audit_log_updated_at"},
		},
		RLSPolicies: []catalog.RLSPolicy{
			{Table: "auth.users", Name: "users_policy"},
			{Table: "auth.audit_log", Name: "audit_log_policy"},
		},
		Grants: []catalog.Grant{
			{ObjectType: "TABLE", Schema: "auth", ObjectName: "users"},
			{ObjectType: "TABLE", Schema: "auth", ObjectName: "audit_log"},
		},
	}
}

func tableNames(tables []catalog.Table) []string {
	names := make([]string, 0, len(tables))
	for _, table := range tables {
		names = append(names, table.QualifiedName())
	}
	return names
}

func roleNames(roles []catalog.Role) []string {
	names := make([]string, 0, len(roles))
	for _, role := range roles {
		names = append(names, role.Name)
	}
	return names
}

func generatedTableNames(tables []schemamodel.Table) []string {
	names := make([]string, 0, len(tables))
	for _, table := range tables {
		names = append(names, table.QualifiedName())
	}
	return names
}

func generatedFieldNames(fields []schemamodel.Field) []string {
	names := make([]string, 0, len(fields))
	for _, field := range fields {
		names = append(names, field.StructName+"."+field.Name)
	}
	return names
}

func generatedIndexNames(indexes []schemamodel.Index) []string {
	names := make([]string, 0, len(indexes))
	for _, index := range indexes {
		names = append(names, index.Name)
	}
	return names
}

func generatedConstraintNames(constraints []schemamodel.Constraint) []string {
	names := make([]string, 0, len(constraints))
	for _, constraint := range constraints {
		names = append(names, constraint.Name)
	}
	return names
}

func generatedTriggerNames(triggers []schemamodel.Trigger) []string {
	names := make([]string, 0, len(triggers))
	for _, trigger := range triggers {
		names = append(names, trigger.Name)
	}
	return names
}

func generatedGrantTargets(grants []schemamodel.Grant) []string {
	names := make([]string, 0, len(grants))
	for _, grant := range grants {
		names = append(names, grant.OnTable)
	}
	return names
}

func columnNames(columns []catalog.Column) []string {
	names := make([]string, 0, len(columns))
	for _, column := range columns {
		names = append(names, column.Name)
	}
	return names
}

func indexNames(indexes []catalog.Index) []string {
	names := make([]string, 0, len(indexes))
	for _, index := range indexes {
		names = append(names, index.Name)
	}
	return names
}

func constraintNames(constraints []catalog.Constraint) []string {
	names := make([]string, 0, len(constraints))
	for _, constraint := range constraints {
		names = append(names, constraint.Name)
	}
	return names
}

func triggerNames(triggers []catalog.Trigger) []string {
	names := make([]string, 0, len(triggers))
	for _, trigger := range triggers {
		names = append(names, trigger.Name)
	}
	return names
}

func policyNames(policies []catalog.RLSPolicy) []string {
	names := make([]string, 0, len(policies))
	for _, policy := range policies {
		names = append(names, policy.Name)
	}
	return names
}

func viewNames(views []catalog.View) []string {
	names := make([]string, 0, len(views))
	for _, view := range views {
		names = append(names, view.QualifiedName())
	}
	return names
}

// extensionVersions lists a read's extensions as name:version in name order,
// so an empty tail is a cleared version rather than a dropped extension.
func extensionVersions(schema *catalog.Database) []string {
	names := make([]string, 0, schema.FeatureObjects.Len())
	for _, object := range must.Must(schema.FeatureObjects.All()) {
		names = append(names, pgextension.Name(object.Ref)+":"+object.Value.(*pgextension.ObservedExtension).Version)
	}
	slices.Sort(names)
	return names
}

func grantTargets(grants []catalog.Grant) []string {
	names := make([]string, 0, len(grants))
	for _, grant := range grants {
		names = append(names, grant.QualifiedTarget())
	}
	return names
}

func TestExcludingReservedStorageRetainsItsOccupiedName(t *testing.T) {
	c := qt.New(t)
	schema := filterFixtureSchema()
	schema.ReservedNames = []catalog.ReservedName{{ProviderID: "fixture", Engine: "postgres", Purpose: "history",
		Identity: objectidentity.NewBuilder(identifier.ForDialect("postgres")).TableParts("", "service_history")}}
	got, report, err := atlasfilter.ExcludeDatabaseReport(ownerSelections(), schema, []string{"service_history"}, "public")
	c.Assert(err, qt.IsNil)
	c.Assert(report.Unmatched, qt.HasLen, 0)
	c.Assert(got.ReservedNames, qt.DeepEquals, schema.ReservedNames)
	got.ReservedNames[0].Purpose = "changed"
	c.Assert(schema.ReservedNames[0].Purpose, qt.Equals, "history")
}

func TestExclude_TableGlobKeepsMatchingColumns(t *testing.T) {
	for _, test := range []struct {
		pattern         string
		realm           bool
		tables, columns int
	}{
		{"public.*_log", true, 1, 2},
		{"*_log", false, 1, 2},
		{"public.*.*_log", true, 2, 1},
		{"public.*_log[type=column]", true, 2, 1},
	} {
		t.Run(test.pattern, func(t *testing.T) {
			c := qt.New(t)
			scope := atlasfilter.Scope{Selections: ownerSelections(), DefaultSchema: "public", RealmRelativePatterns: test.realm, Exclude: []string{test.pattern}}
			live, err := atlasfilter.ScopeDatabase(&catalog.Database{Tables: []catalog.Table{
				{Schema: "public", Name: "users", Columns: []catalog.Column{{Name: "id"}, {Name: "audit_log"}}},
				{Schema: "public", Name: "app_log"},
			}}, scope)
			c.Assert(err, qt.IsNil)
			c.Assert(live.Tables, qt.HasLen, test.tables)
			c.Assert(live.Tables[0].Columns, qt.HasLen, test.columns)
			desired, err := atlasfilter.ScopeGenerated(&schemamodel.Database{
				Tables: []schemamodel.Table{{Schema: "public", Name: "users", StructName: "U"}, {Schema: "public", Name: "app_log", StructName: "A"}},
				Fields: []schemamodel.Field{{StructName: "U", Name: "id"}, {StructName: "U", Name: "audit_log"}},
			}, scope)
			c.Assert(err, qt.IsNil)
			c.Assert(desired.Tables, qt.HasLen, test.tables)
			c.Assert(desired.Fields, qt.HasLen, test.columns)
		})
	}
}

func TestExclude_ChildGlobKeepsDotsInsideNames(t *testing.T) {
	for _, schema := range []string{"s.x", `s".x`} {
		t.Run(schema, func(t *testing.T) {
			c := qt.New(t)
			live := &catalog.Database{Tables: []catalog.Table{{Schema: schema, Name: "t"}},
				Indexes: []catalog.Index{{Schema: schema, TableName: "t", Name: "handmade"}, {Schema: schema, TableName: "t", Name: "other"}}}
			filtered, err := atlasfilter.ExcludeDatabase(ownerSelections(), live, []string{"*.t.handmade"})
			c.Assert(err, qt.IsNil)
			c.Assert(filtered.Indexes, qt.DeepEquals, live.Indexes[1:])
		})
	}
}
