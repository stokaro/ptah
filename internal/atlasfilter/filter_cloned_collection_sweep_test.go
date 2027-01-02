package atlasfilter_test

import (
	"reflect"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/feature/pgextension"
	"ptah.run/internal/atlasfilter"
)

// clonedCollectionRow describes one collection cloneDatabase copies, together
// with a selector that names a real object of that kind and a selector that
// names nothing.
//
// This table exists because the same defect was found three times on this
// branch, one object kind further along each time: a collection that is read
// and rendered but never offered to the exclude patterns makes every selector
// naming one of its objects look empty, and the unmatched-selector refusal then
// fails `schema apply` while asserting something factually false. The rows are
// checked against the struct by reflection in
// TestExcludeDatabaseReport_SweepCoversEveryClonedCollection, so a collection
// added to [catalog.Database] reddens this file until it is answered here.
type clonedCollectionRow struct {
	// field is the [catalog.Database] field name, and the key the
	// reflection guard matches against.
	field string
	// present names a real object of this kind in sweptCollectionFixture.
	present string
	// absent is the same shape of selector naming an object that is not there.
	// It keeps "ask the patterns" from degrading into "mark unconditionally",
	// which would satisfy every present row and lose the refusal entirely.
	absent string
	// seed puts this row's objects into the shared fixture.
	seed func(*catalog.Database)
}

func clonedCollectionRows() []clonedCollectionRow {
	return []clonedCollectionRow{
		{field: "FullTextCatalogs", present: "products_ft", absent: "absent_ft", seed: func(s *catalog.Database) {
			s.FullTextCatalogs = []schemaext.FullTextCatalog{{Name: "products_ft"}}
		}},
		{field: "FullTextIndexes", present: "users", absent: "absent_owner", seed: func(s *catalog.Database) {
			s.FullTextIndexes = []schemaext.FullTextIndex{{Table: "users", Key: "pk_users", Columns: []string{"name"}}}
		}},
		{field: "DefinedTypes", present: "contact_code", absent: "absent_type", seed: func(s *catalog.Database) {
			s.DefinedTypes = []schemaext.SQLServerType{{Name: "contact_code", Base: "int"}}
		}},
		{field: "Dictionaries", present: "phone_book", absent: "absent_dictionary", seed: func(s *catalog.Database) {
			s.Dictionaries = []schemaext.Dictionary{{Name: "phone_book"}}
		}},
		{
			field: "Schemas", present: "app", absent: "nosuch_schema",
			seed: func(s *catalog.Database) {
				s.Schemas = append(s.Schemas,
					catalog.Schema{Name: "public"},
					catalog.Schema{Name: "app"})
			},
		},
		{
			field: "Tables", present: "users", absent: "nosuch_table",
			seed: func(s *catalog.Database) {
				s.Tables = append(s.Tables, catalog.Table{
					Name:    "users",
					Columns: []catalog.Column{{Name: "id"}, {Name: "name"}},
				})
			},
		},
		{
			field: "Enums", present: "mood", absent: "nosuch_enum",
			seed: func(s *catalog.Database) {
				s.Enums = append(s.Enums, catalog.Enum{Name: "mood"})
			},
		},
		{
			field: "Indexes", present: "users.users_name_idx", absent: "users.nosuch_idx",
			seed: func(s *catalog.Database) {
				s.Indexes = append(s.Indexes, catalog.Index{
					Name: "users_name_idx", TableName: "users", Columns: []string{"name"},
				})
			},
		},
		{
			field: "Constraints", present: "users.users_name_chk", absent: "users.nosuch_chk",
			seed: func(s *catalog.Database) {
				s.Constraints = append(s.Constraints, catalog.Constraint{
					Name: "users_name_chk", TableName: "users", Type: "CHECK",
				})
			},
		},
		{
			field: "Functions", present: "fn_audit", absent: "nosuch_function",
			seed: func(s *catalog.Database) {
				s.Functions = append(s.Functions, catalog.Function{Name: "fn_audit"})
			},
		},
		{
			field: "Sequences", present: "order_seq", absent: "nosuch_sequence",
			seed: func(s *catalog.Database) {
				s.Sequences = append(s.Sequences, catalog.Sequence{Name: "order_seq"})
			},
		},
		{
			field: "Views", present: "v_users", absent: "nosuch_view",
			seed: func(s *catalog.Database) {
				s.Views = append(s.Views, catalog.View{Name: "v_users"})
			},
		},
		{
			// Filtered as a view is: a view the read holds no definition of
			// leaves the comparison's refusal where a selector leaves it out.
			field: "UnreadViews", present: "v_locked", absent: "nosuch_unread_view",
			seed: func(s *catalog.Database) {
				s.UnreadViews = append(s.UnreadViews, catalog.UnreadView{Name: "v_locked", Reason: "it is created WITH ENCRYPTION"})
			},
		},
		{
			field: "MatViews", present: "mv_users", absent: "nosuch_matview",
			seed: func(s *catalog.Database) {
				s.MatViews = append(s.MatViews, catalog.MaterializedView{Name: "mv_users"})
			},
		},
		{
			field: "Triggers", present: "users.users_audit_trg", absent: "users.nosuch_trg",
			seed: func(s *catalog.Database) {
				s.Triggers = append(s.Triggers, catalog.Trigger{
					Name: "users_audit_trg", Table: "users",
				})
			},
		},
		{
			field: "RLSPolicies", present: "users.users_policy", absent: "users.nosuch_policy",
			seed: func(s *catalog.Database) {
				s.RLSPolicies = append(s.RLSPolicies, catalog.RLSPolicy{
					Name: "users_policy", Table: "users",
				})
			},
		},
		{
			field: "Roles", present: "app_role", absent: "nosuch_role",
			seed: func(s *catalog.Database) {
				s.Roles = append(s.Roles, catalog.Role{Name: "app_role"})
			},
		},
		{
			// An ownership row names both ends a selector can reach: the role
			// that owns and the object owned. This row names the object, and
			// the owner is a name no other row uses.
			field: "ObjectOwners", present: "owned_table", absent: "nosuch_owned_object",
			seed: func(s *catalog.Database) {
				s.ObjectOwners = append(s.ObjectOwners, catalog.ObjectOwner{
					Kind: "table", Name: "owned_table", Owner: "owner_role", OwnerCanLogin: new(true),
				})
			},
		},
		{
			// An earlier filter took the owning role out. The row leaves with
			// its object, so a selector that names the object is asked here,
			// and the object is a name no other row uses.
			field: "ObjectOwnersOutOfScope", present: "departed_owners_view", absent: "nosuch_departed_owners_view",
			seed: func(s *catalog.Database) {
				s.ObjectOwnersOutOfScope = append(s.ObjectOwnersOutOfScope, catalog.ObjectOwner{
					Kind: "view", Name: "departed_owners_view", Owner: "departed_role",
				})
			},
		},
		{
			// A membership names no object of its own; both of its ends are
			// roles, so the `role` selector is what answers it. The seeded
			// role name is one no other row uses, so this row's selector can
			// only be matched by the membership filter.
			field: "RoleMemberships", present: "reporting_role", absent: "nosuch_role_membership",
			seed: func(s *catalog.Database) {
				s.RoleMemberships = append(s.RoleMemberships, catalog.RoleMembership{
					Role: "reporting_role", Member: "app_role",
				})
			},
		},
		{
			// Access to every relation belongs to a role, so the `role`
			// selector answers it, with a name no other row uses.
			field: "WideAccess", present: "auditor_wide_role", absent: "nosuch_wide_role",
			seed: func(s *catalog.Database) {
				s.WideAccess = append(s.WideAccess, catalog.WideAccess{Role: "auditor_wide_role", Read: true, Source: "pg_read_all_data"})
			},
		},
		{
			// A grant on every table belongs to a role too, with a name no
			// other row uses.
			field: "WideGrants", present: "auditor_global_role", absent: "nosuch_global_role",
			seed: func(s *catalog.Database) {
				s.WideGrants = append(s.WideGrants, catalog.WideGrant{Role: "auditor_global_role", Privilege: "SELECT", Grant: "SELECT ON *.*"})
			},
		},
		{
			// The role-qualified target names the grant and nothing else; the
			// bare object name would be answered by the table instead.
			field: "Grants", present: "app_role.users", absent: "app_role.nosuch_table",
			seed: func(s *catalog.Database) {
				s.Grants = append(s.Grants, catalog.Grant{
					Role: "app_role", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "users",
				})
			},
		},
		{
			// Available versions are planning inputs. Only the installed
			// prerequisite answers its selector. The extension that could
			// be installed does not exist in this database.
			field: "ExtensionRequirements", present: "cube", absent: "earthdistance",
			seed: func(s *catalog.Database) {
				s.ExtensionRequirements = []schemaext.ExtensionRequirement{{Name: "earthdistance", Version: "1.1", Default: true, Required: "cube"}}
				cube := must.Must(pgextension.ObservedObject(pgextension.Ref("cube"), pgextension.ObservedExtension{Schema: "public", Version: "1.5"}))
				s.FeatureObjects = must.Must(s.FeatureObjects.With(cube))
			},
		},
		{
			field: "ReservedNames", present: "service_history", absent: "nosuch_service_history",
			seed: func(s *catalog.Database) {
				s.ReservedNames = append(s.ReservedNames, catalog.ReservedName{ProviderID: "fixture", Engine: "postgres", Purpose: "history", Identity: objectidentity.NewBuilder(identifier.ForDialect("postgres")).TableParts("", "service_history")})
			},
		},
		{
			// Not filtered, and correctly so: these roles are outside the
			// description, so there is nothing to subtract. They are still
			// ASKED, because "this selector protected nothing" is false for an
			// object that is already out.
			field: "RolesOutOfScope", present: "cluster_role", absent: "nosuch_cluster_role",
			seed: func(s *catalog.Database) {
				s.RolesOutOfScope = append(s.RolesOutOfScope, catalog.Role{Name: "cluster_role"})
			},
		},
		{
			// Not filtered, as the roles out of scope are not: the read did not
			// cover these schemas, so they are outside the description. They
			// are still ASKED.
			field: "SchemasOutOfScope", present: "ops", absent: "nosuch_schema_out_of_scope",
			seed: func(s *catalog.Database) {
				s.SchemasOutOfScope = append(s.SchemasOutOfScope, "ops")
			},
		},
		{
			// Not filtered, as the roles out of scope are not: the read did not
			// read these principals, so they are outside the description, and
			// a role holding one is skipped by the reach rules whatever a
			// filter keeps. They are still ASKED.
			field: "UnreadRoles", present: "legacy_login", absent: "nosuch_unread_role",
			seed: func(s *catalog.Database) {
				s.UnreadRoles = append(s.UnreadRoles, catalog.UnreadRole{Name: "legacy_login", Cause: "it is a login"})
			},
		},
		{
			// Not filtered either, and for a sharper reason than the roles
			// above: this list is what the SQLite comparison refusal reads, and
			// the whole point is that it survives the exclusion of the table it
			// names. Narrowing it would remove the refusal on precisely the run
			// that plans DROP TABLE for a module's storage
			// (stokaro/ptah#1028). It is still ASKED, so `--exclude docs` is
			// not reported as protecting nothing while the run is refused over
			// the object `docs` names.
			field: "UnregisteredVirtualTables", present: "legacy_docs", absent: "nosuch_virtual_table",
			seed: func(s *catalog.Database) {
				s.UnregisteredVirtualTables = append(s.UnregisteredVirtualTables,
					catalog.VirtualTable{Name: "legacy_docs", Module: "fts4"})
			},
		},
		{
			// Not filtered, as reserved storage is not: the read found the
			// table and left it out, so it is outside the description, and
			// the comparison refusal reads this list. It is still ASKED, so an
			// exclusion that names it is not reported as matching nothing.
			field: "UnreadTables", present: "orphan_replica", absent: "nosuch_unread_table",
			seed: func(s *catalog.Database) {
				s.UnreadTables = append(s.UnreadTables, catalog.UnreadTable{
					Identity: objectidentity.NewBuilder(identifier.ForDialect("postgres")).TableParts("", "orphan_replica"),
					Reason:   "orphan_replica is a replica table"})
			},
		},
		{
			// Not filtered: an earlier filter took the table out, and the
			// database still holds it. It is still ASKED, for the reason
			// UnreadTables is.
			field: "TablesOutOfScope", present: "archived_orders", absent: "nosuch_archived_table",
			seed: func(s *catalog.Database) {
				s.TablesOutOfScope = append(s.TablesOutOfScope, "archived_orders")
			},
		},
		{
			// Not filtered, for the reason TablesOutOfScope is not: the
			// database still holds the object, and a derived constraint name
			// passes over it. It is still ASKED.
			field: "NamesOutOfScope", present: "archived_view", absent: "nosuch_archived_view",
			seed: func(s *catalog.Database) {
				s.NamesOutOfScope = append(s.NamesOutOfScope, catalog.ObjectName{Name: "archived_view", Kind: "view"})
			},
		},
		{
			// Filtered: a selector that names the object takes it out of the
			// report, and is matched while it does.
			field: "UnmodeledObjects", present: "nightly_cleanup", absent: "nosuch_event",
			seed: func(s *catalog.Database) {
				s.UnmodeledObjects = append(s.UnmodeledObjects,
					catalog.UnmodeledObject{Kind: "event", Reason: "the account cannot list them"},
					catalog.UnmodeledObject{Kind: "event", Name: "nightly_cleanup", Reason: "nothing compares it"})
			},
		},
		{
			// Not filtered either: the database holds the object whatever a
			// selection keeps, and a plan that drops its table must still see
			// it. It is still ASKED, for the reason UnreadTables is.
			field: "RemovalBlockers", present: "stream_one", absent: "nosuch_stream",
			seed: func(s *catalog.Database) {
				s.RemovalBlockers = append(s.RemovalBlockers,
					catalog.RemovalBlocker{Schema: "public", Table: "users", Kind: "change_stream", Name: "stream_one", Columns: []string{"id"}})
			},
		},
		{
			// Not filtered: a caller a selection leaves out still makes the
			// server refuse the drop of a function the plan covers.
			field: "RoutineUses", present: "sumsq", absent: "nosuch_aggregate",
			seed: func(s *catalog.Database) {
				s.RoutineUses = append(s.RoutineUses, catalog.RoutineUse{Schema: "public", Name: "add_square", Arguments: "double precision, double precision",
					By: objectidentity.NewBuilder(identifier.ForDialect("postgres")).Function("sumsq", "double precision"), Label: "aggregate sumsq(double precision)"})
			},
		},
		{
			// Not filtered, for the reason RemovalBlockers is not: a plan that
			// changes a column of a kept table must still see what reads it.
			field: "ColumnDependents", present: "users_email_stats", absent: "nosuch_stats",
			seed: func(s *catalog.Database) {
				s.ColumnDependents = append(s.ColumnDependents, catalog.ColumnDependent{
					Schema: "public", Table: "users", Kind: catalog.ColumnDependentStatistics, Name: "users_email_stats", Columns: []string{"email"},
				})
			},
		},
		{
			// Not filtered: a DROP of the view takes the rule whatever a
			// selection leaves out, and a plan that creates the view again puts
			// it back.
			field: "ViewParts", present: "active_users.keep_rows", absent: "active_users.nosuch_rule",
			seed: func(s *catalog.Database) {
				s.ViewParts = append(s.ViewParts, catalog.ViewParts{Name: "active_users", Attached: []catalog.ViewAttachment{{
					Kind: catalog.ViewRule, Name: "keep_rows", Statement: "CREATE RULE keep_rows AS ON DELETE TO active_users DO INSTEAD NOTHING",
				}}})
			},
		},
		{
			// Not filtered: the server applies its default privileges to every
			// object the plan creates.
			field: "CreationPrivileges", present: "future_reader", absent: "nosuch_future_reader",
			seed: func(s *catalog.Database) {
				s.CreationPrivileges = append(s.CreationPrivileges, catalog.CreationPrivilege{ObjectType: "TABLE", Role: "future_reader", Privilege: "SELECT"})
			},
		},
		{
			// Not filtered: a plan that gives a view back to the role has to act
			// as it, whatever a selection says of the role.
			field: "RolesNotInherited", present: "report_owner", absent: "nosuch_report_owner",
			seed: func(s *catalog.Database) {
				s.RolesNotInherited = append(s.RolesNotInherited, "report_owner")
			},
		},
	}
}

// sweptCollectionFixture holds one real object of every collection
// cloneDatabase copies, so each row's selector is tested against a state that
// also contains every other kind.
func sweptCollectionFixture() *catalog.Database {
	schema := &catalog.Database{}
	for _, row := range clonedCollectionRows() {
		row.seed(schema)
	}
	return schema
}

// clonedDatabaseCollectionFields derives the collection list from the struct
// rather than repeating it, so the sweep cannot silently fall behind
// [catalog.Database]. Every slice-typed field is a collection
// cloneDatabase copies; NotDescribed is a coverage set rather than a slice and
// carries no objects a selector could name.
func clonedDatabaseCollectionFields() []string {
	schemaType := reflect.TypeFor[catalog.Database]()
	fields := make([]string, 0, schemaType.NumField())
	for field := range schemaType.Fields() {
		if field.Type.Kind() != reflect.Slice {
			continue
		}
		fields = append(fields, field.Name)
	}
	slices.Sort(fields)
	return fields
}

// TestExcludeDatabaseReport_SweepCoversEveryClonedCollection is the guard that
// makes the rest of this file a sweep rather than a list someone remembered to
// extend. A collection added to [catalog.Database] has no row here until
// somebody writes one, and this test names it.
func TestExcludeDatabaseReport_SweepCoversEveryClonedCollection(t *testing.T) {
	c := qt.New(t)

	rows := clonedCollectionRows()
	covered := make([]string, 0, len(rows))
	for _, row := range rows {
		covered = append(covered, row.field)
	}
	slices.Sort(covered)

	c.Assert(covered, qt.DeepEquals, clonedDatabaseCollectionFields())
}

// TestExcludeDatabaseReport_EveryClonedCollectionAnswersItsSelector is the rule
// the branch's own documentation states: a selector is only ever called empty by
// a filter that asked it.
//
// Red without the Schemas fix on the `Schemas` row, which reports ["app"]
// against a description that renders `schema "app"`.
func TestExcludeDatabaseReport_EveryClonedCollectionAnswersItsSelector(t *testing.T) {
	for _, row := range clonedCollectionRows() {
		t.Run(row.field, func(t *testing.T) {
			c := qt.New(t)

			_, report, err := atlasfilter.ExcludeDatabaseReport(ownerSelections(),
				sweptCollectionFixture(), []string{row.present}, "public")

			c.Assert(err, qt.IsNil)
			c.Assert(report.Unmatched, qt.IsNil)
		})
	}
}

// TestExcludeDatabaseReport_EveryClonedCollectionStillReportsAnAbsentSelector is
// the inverse mutant of the table above, one row per collection.
//
// "Ask the patterns" must stay a name test. A filter that marked every pattern
// whenever its collection was non-empty would satisfy every row above and trade
// a false refusal for a lost one, which is the worse direction: an exclude
// selector that protects nothing would go back to being silent.
func TestExcludeDatabaseReport_EveryClonedCollectionStillReportsAnAbsentSelector(t *testing.T) {
	for _, row := range clonedCollectionRows() {
		t.Run(row.field, func(t *testing.T) {
			c := qt.New(t)

			_, report, err := atlasfilter.ExcludeDatabaseReport(ownerSelections(),
				sweptCollectionFixture(), []string{row.absent}, "public")

			c.Assert(err, qt.IsNil)
			c.Assert(report.Unmatched, qt.DeepEquals, []string{row.absent})
		})
	}
}

// schemaScopedFixture holds objects in the default schema and in a second one,
// so a schema selector's reach can be asserted rather than assumed.
func schemaScopedFixture() *catalog.Database {
	return &catalog.Database{
		Schemas: []catalog.Schema{{Name: "public"}, {Name: "app"}},
		Tables: []catalog.Table{
			{Name: "users", Columns: []catalog.Column{{Name: "id"}}},
			{Schema: "app", Name: "orders", Columns: []catalog.Column{{Name: "id"}}},
		},
		Enums: []catalog.Enum{
			{Name: "mood"},
			{Schema: "app", Name: "color"},
		},
		Sequences: []catalog.Sequence{{Schema: "app", Name: "app_seq"}},
		Views:     []catalog.View{{Schema: "app", Name: "v_orders"}},
		Grants: []catalog.Grant{
			{Role: "app_role", Privilege: "USAGE", ObjectType: "SCHEMA", ObjectName: "app"},
		},
	}
}

// databaseTableNames and databaseQualifiedEnumNames qualify with the owning
// schema, so a row can tell "the object in app left" from "the object in public
// left". The package's existing databaseEnumNames reports the bare name, which
// cannot distinguish the two enums this fixture holds.
func databaseTableNames(tables []catalog.Table) []string {
	names := make([]string, 0, len(tables))
	for _, table := range tables {
		names = append(names, catalog.QualifyTableName(table.Schema, table.Name))
	}
	return names
}

func databaseQualifiedEnumNames(enums []catalog.Enum) []string {
	names := make([]string, 0, len(enums))
	for _, value := range enums {
		names = append(names, catalog.QualifyTableName(value.Schema, value.Name))
	}
	return names
}

// TestExcludeDatabase_SchemaSelectorTakesTheSchemaContentsWithIt pins the keep
// decision, which is the destructive half of the same defect. Marking the
// selector matched without filtering would satisfy the report tables above and
// still plan `DROP TABLE "app"."orders"` for the object the selector was
// written to protect.
//
// Every row names the same schema a different way, so every row owes the same
// object set: a spelling that dropped the schema but left a sequence inside it
// is a partial sweep, and a partial sweep is the defect. That is why the
// expectation is in the body rather than in the rows.
//
// The expectation is the object set the pinned community binary produced for
// the same selector against the same fixture shape, in the `-s public -s app`
// scope ptah-compat exposes.
func TestExcludeDatabase_SchemaSelectorTakesTheSchemaContentsWithIt(t *testing.T) {
	tests := []struct {
		name    string
		pattern string
	}{
		{
			name:    "a schema selector removes the schema and everything in it",
			pattern: "app",
		},
		{
			name:    "a glob covering the schema name reaches it the same way",
			pattern: "ap*",
		},
		{
			name:    "the type selector names the same schema",
			pattern: "app[type=schema]",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := atlasfilter.ExcludeDatabaseWithDefaultSchema(ownerSelections(),
				schemaScopedFixture(), []string{test.pattern}, "public")

			c.Assert(err, qt.IsNil)
			c.Assert(databaseSchemaNames(got.Schemas), qt.DeepEquals, []string{"public"})
			c.Assert(databaseTableNames(got.Tables), qt.DeepEquals, []string{"users"})
			c.Assert(databaseQualifiedEnumNames(got.Enums), qt.DeepEquals, []string{"mood"})
			c.Assert(got.Sequences, qt.HasLen, 0)
			c.Assert(got.Views, qt.HasLen, 0)
			c.Assert(got.Grants, qt.HasLen, 0)
		})
	}
}

// TestExcludeDatabase_SelectorsThatNameNoSchemaKeepEverySchema is the boundary
// the sweep above must not cross, and the control that keeps it honest: a
// filter that removed a schema whenever any object in it matched would satisfy
// every row above and take the schema with it here.
//
// `app` is not a match for the glob `app.*`, so the two-part spelling takes the
// contents and leaves the schema entry; a selector naming an object in the
// default schema leaves both schemas alone. The rows differ only in what
// survives inside the schemas, which is what the row carries.
func TestExcludeDatabase_SelectorsThatNameNoSchemaKeepEverySchema(t *testing.T) {
	tests := []struct {
		name       string
		pattern    string
		wantTables []string
		wantEnums  []string
	}{
		{
			name:       "the two-part spelling removes the contents and keeps the schema",
			pattern:    "app.*",
			wantTables: []string{"users"},
			wantEnums:  []string{"mood"},
		},
		{
			name:       "a selector naming no schema removes no schema",
			pattern:    "users",
			wantTables: []string{"app.orders"},
			wantEnums:  []string{"mood", "app.color"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := atlasfilter.ExcludeDatabaseWithDefaultSchema(ownerSelections(),
				schemaScopedFixture(), []string{test.pattern}, "public")

			c.Assert(err, qt.IsNil)
			c.Assert(databaseSchemaNames(got.Schemas), qt.DeepEquals, []string{"public", "app"})
			c.Assert(databaseTableNames(got.Tables), qt.DeepEquals, test.wantTables)
			c.Assert(databaseQualifiedEnumNames(got.Enums), qt.DeepEquals, test.wantEnums)
		})
	}
}

// TestExcludeGenerated_SchemaSelectorTakesTheSchemaContentsWithIt is the
// desired-side mirror. Both sides of a comparison must subtract the same
// objects: a schema removed from the introspected side alone would come back as
// a CREATE SCHEMA, together with everything the selector was protecting.
func TestExcludeGenerated_SchemaSelectorTakesTheSchemaContentsWithIt(t *testing.T) {
	c := qt.New(t)
	schema := &schemamodel.Database{
		Schemas: []schemamodel.Schema{{Name: "public"}, {Name: "app"}},
		Tables: []schemamodel.Table{
			{StructName: "User", Name: "users"},
			{StructName: "Order", Schema: "app", Name: "orders"},
		},
		Enums: []schemamodel.Enum{
			{Name: "mood", Values: []string{"happy"}},
			{Name: "app.color", Values: []string{"red"}},
		},
		Sequences: []schemamodel.Sequence{{Schema: "app", Name: "app_seq"}},
		Functions: []schemamodel.Function{{Name: "app.fn_app"}},
	}

	got, report, err := atlasfilter.ExcludeGeneratedReport(ownerSelections(), schema, []string{"app"}, "public")

	c.Assert(err, qt.IsNil)
	c.Assert(report.Unmatched, qt.IsNil)
	c.Assert(generatedSchemaNames(got.Schemas), qt.DeepEquals, []string{"public"})
	c.Assert(generatedTableNames(got.Tables), qt.DeepEquals, []string{"users"})
	c.Assert(generatedEnumNames(got.Enums), qt.DeepEquals, []string{"mood"})
	c.Assert(got.Sequences, qt.HasLen, 0)
	c.Assert(got.Functions, qt.HasLen, 0)
}

// TestExcludeDatabaseReport_AnAllRolesDefaultNamesNoRole keeps a FOR ALL ROLES
// default from answering a role selector. The read records it with an empty
// grantor, but the database holds no named role.
func TestExcludeDatabaseReport_AnAllRolesDefaultNamesNoRole(t *testing.T) {
	c := qt.New(t)

	_, report, err := atlasfilter.ExcludeDatabaseReport(ownerSelections(), &catalog.Database{
		FeatureCoverage: must.Must(pgdefaultprivilege.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, []schemaext.SubjectCoverage{{
			Kind:      pgdefaultprivilege.DefaultPrivilegeKind,
			Subject:   must.Must(pgdefaultprivilege.ClassRef(pgdefaultprivilege.Class{Schema: "public", ObjectType: "TABLES"}, identifier.ForDialect("postgres"))),
			Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "all-role defaults are not described"},
		}})),
	}, []string{"*[type=role]"}, "public")

	c.Assert(err, qt.IsNil)
	c.Assert(report.Unmatched, qt.DeepEquals, []string{"*[type=role]"})
}

// TestExcludeDatabaseReport_WideAccessNotReadStaysNotRead filters a read that
// did not establish the access to every relation, and one that found none.
// The first must stay nil and the second empty, since the security analysis
// measures a role's reach only over a read that established it.
func TestExcludeDatabaseReport_WideAccessNotReadStaysNotRead(t *testing.T) {
	c := qt.New(t)
	notRead := &catalog.Database{Tables: []catalog.Table{{Name: "users"}}}
	foundNone := &catalog.Database{Tables: []catalog.Table{{Name: "users"}}, WideAccess: make([]catalog.WideAccess, 0)}

	filteredNotRead, _, err := atlasfilter.ExcludeDatabaseReport(ownerSelections(), notRead, []string{"users"}, "public")
	c.Assert(err, qt.IsNil)
	filteredNone, _, err := atlasfilter.ExcludeDatabaseReport(ownerSelections(), foundNone, []string{"users"}, "public")
	c.Assert(err, qt.IsNil)

	c.Assert(filteredNotRead.WideAccess, qt.IsNil)
	c.Assert(filteredNone.WideAccess, qt.IsNotNil)
	c.Assert(filteredNone.WideAccess, qt.HasLen, 0)
}

func TestExcludeDatabaseReport_CopiesInstallationRequirements(t *testing.T) {
	c := qt.New(t)
	input := sweptCollectionFixture()
	filtered, _, err := atlasfilter.ExcludeDatabaseReport(ownerSelections(), input, []string{"cube"}, "public")
	c.Assert(err, qt.IsNil)
	c.Assert(filtered.ExtensionRequirements, qt.HasLen, 1)
	c.Assert(filtered.ExtensionRequirements, qt.DeepEquals, input.ExtensionRequirements)
	filtered.ExtensionRequirements[0].Required = "modified"
	c.Assert(input.ExtensionRequirements[0].Required, qt.Equals, "cube")
}
