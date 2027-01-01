package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/pgreservedrole"
	"ptah.run/migration/schemadiff/internal/compare"
)

func TestRolesComparison(t *testing.T) {
	t.Run("no roles in either schema", func(t *testing.T) {
		c := qt.New(t)
		desired := &schemamodel.Database{Roles: make([]schemamodel.Role, 0)}
		database := &catalog.Database{Roles: make([]catalog.Role, 0)}
		diff := &difftypes.SchemaDiff{}

		compare.Roles(desired, database, diff, identifier.Semantics{}, compare.CoverageOf(desired, database))

		c.Assert(diff.RolesAdded, qt.HasLen, 0)
		c.Assert(diff.RolesRemoved, qt.HasLen, 0)
		c.Assert(diff.RolesModified, qt.HasLen, 0)
	})

	t.Run("roles added", func(t *testing.T) {
		c := qt.New(t)
		desired := &schemamodel.Database{
			Roles: []schemamodel.Role{
				{Name: "app_user", Login: true},
				{Name: "admin_user", Login: true, Superuser: true},
			},
		}
		database := &catalog.Database{Roles: make([]catalog.Role, 0)}
		diff := &difftypes.SchemaDiff{}

		compare.Roles(desired, database, diff, identifier.Semantics{}, compare.CoverageOf(desired, database))

		c.Assert(diff.RolesAdded, qt.HasLen, 2)
		c.Assert(diff.RolesAdded.Names(), qt.Contains, "app_user")
		c.Assert(diff.RolesAdded.Names(), qt.Contains, "admin_user")
		c.Assert(diff.RolesRemoved, qt.HasLen, 0)
		c.Assert(diff.RolesModified, qt.HasLen, 0)
	})

	t.Run("roles not automatically removed", func(t *testing.T) {
		c := qt.New(t)
		desired := &schemamodel.Database{Roles: make([]schemamodel.Role, 0)}
		database := &catalog.Database{
			Roles: []catalog.Role{
				{Name: "old_role", Login: true},
				{Name: "legacy_role", Login: false},
			},
		}
		diff := &difftypes.SchemaDiff{}

		compare.Roles(desired, database, diff, identifier.Semantics{}, compare.CoverageOf(desired, database))

		// Roles should not be automatically removed for safety
		c.Assert(diff.RolesAdded, qt.HasLen, 0)
		c.Assert(diff.RolesRemoved, qt.HasLen, 0)
		c.Assert(diff.RolesModified, qt.HasLen, 0)
	})

	t.Run("roles modified", func(t *testing.T) {
		c := qt.New(t)
		desired := &schemamodel.Database{
			Roles: []schemamodel.Role{
				{Name: "app_user", Login: true, CreateDB: true},
			},
		}
		database := &catalog.Database{
			Roles: []catalog.Role{
				{Name: "app_user", Login: false, CreateDB: false},
			},
		}
		diff := &difftypes.SchemaDiff{}

		compare.Roles(desired, database, diff, identifier.Semantics{}, compare.CoverageOf(desired, database))

		c.Assert(diff.RolesAdded, qt.HasLen, 0)
		c.Assert(diff.RolesRemoved, qt.HasLen, 0)
		c.Assert(diff.RolesModified, qt.HasLen, 1)
		c.Assert(diff.RolesModified[0].RoleName, qt.Equals, "app_user")
		c.Assert(diff.RolesModified[0].Changes, qt.HasLen, 2)
		c.Assert(diff.RolesModified[0].Changes["login"], qt.Equals, "false -> true")
		c.Assert(diff.RolesModified[0].Changes["createdb"], qt.Equals, "false -> true")
	})

	t.Run("mixed changes", func(t *testing.T) {
		c := qt.New(t)
		desired := &schemamodel.Database{
			Roles: []schemamodel.Role{
				{Name: "app_user", Login: true},        // Modified
				{Name: "new_role", Login: true},        // Added
				{Name: "unchanged_role", Login: false}, // Unchanged
			},
		}
		database := &catalog.Database{
			Roles: []catalog.Role{
				{Name: "app_user", Login: false},       // Modified
				{Name: "old_role", Login: true},        // Removed
				{Name: "unchanged_role", Login: false}, // Unchanged
			},
		}
		diff := &difftypes.SchemaDiff{}

		compare.Roles(desired, database, diff, identifier.Semantics{}, compare.CoverageOf(desired, database))

		c.Assert(diff.RolesAdded, qt.HasLen, 1)
		c.Assert(diff.RolesAdded[0].Name, qt.Equals, "new_role")

		// Roles are not automatically removed for safety
		c.Assert(diff.RolesRemoved, qt.HasLen, 0)

		c.Assert(diff.RolesModified, qt.HasLen, 1)
		c.Assert(diff.RolesModified[0].RoleName, qt.Equals, "app_user")
		c.Assert(diff.RolesModified[0].Changes["login"], qt.Equals, "false -> true")
	})

	t.Run("results are sorted", func(t *testing.T) {
		c := qt.New(t)
		desired := &schemamodel.Database{
			Roles: []schemamodel.Role{
				{Name: "z_role", Login: true},
				{Name: "a_role", Login: true},
				{Name: "m_role", Login: true, CreateDB: true},
			},
		}
		database := &catalog.Database{
			Roles: []catalog.Role{
				{Name: "z_old", Login: true},
				{Name: "a_old", Login: true},
				{Name: "m_role", Login: false, CreateDB: false},
			},
		}
		diff := &difftypes.SchemaDiff{}

		compare.Roles(desired, database, diff, identifier.Semantics{}, compare.CoverageOf(desired, database))

		// Check added roles are sorted
		c.Assert(diff.RolesAdded.Names(), qt.DeepEquals, []string{"a_role", "z_role"})

		// Roles are not automatically removed for safety
		c.Assert(diff.RolesRemoved, qt.HasLen, 0)

		// Check modified roles are sorted
		c.Assert(diff.RolesModified, qt.HasLen, 1)
		c.Assert(diff.RolesModified[0].RoleName, qt.Equals, "m_role")
	})
}

func TestRolesTreatsOutOfScopeRolesAsPresent(t *testing.T) {
	// PostgreSQL roles are cluster-wide, so a reader scoped to one schema
	// leaves out roles that exist on the server (stokaro/ptah#1267). Reading
	// that silence as absence plans CREATE ROLE for a role that is already
	// there, and the server refuses it at SQLSTATE 42710 -- the failure that
	// took stokaro/ptah#1273's integration job red three times. Existence has
	// to come from both lists.

	t.Run("plans no create for a role the description leaves out", func(t *testing.T) {
		c := qt.New(t)
		desired := &schemamodel.Database{
			Roles: []schemamodel.Role{{Name: "admin_user", Login: true, Superuser: true}},
		}
		database := &catalog.Database{
			Roles: make([]catalog.Role, 0),
			RolesOutOfScope: []catalog.Role{
				{Name: "admin_user", Login: true, Superuser: true},
			},
		}
		diff := &difftypes.SchemaDiff{}

		compare.Roles(desired, database, diff, identifier.Semantics{}, compare.CoverageOf(desired, database))

		c.Assert(diff.RolesAdded, qt.HasLen, 0)
		c.Assert(diff.RolesRemoved, qt.HasLen, 0)
		c.Assert(diff.RolesModified, qt.HasLen, 0)
	})

	t.Run("still plans a create for a role that exists nowhere", func(t *testing.T) {
		c := qt.New(t)
		desired := &schemamodel.Database{
			Roles: []schemamodel.Role{
				{Name: "admin_user", Login: true},
				{Name: "brand_new_user", Login: true},
			},
		}
		database := &catalog.Database{
			RolesOutOfScope: []catalog.Role{{Name: "admin_user", Login: true}},
		}
		diff := &difftypes.SchemaDiff{}

		compare.Roles(desired, database, diff, identifier.Semantics{}, compare.CoverageOf(desired, database))

		c.Assert(diff.RolesAdded.Names(), qt.DeepEquals, []string{"brand_new_user"})
	})

	t.Run("still alters a role the description leaves out", func(t *testing.T) {
		c := qt.New(t)
		// Scoping the description must not cost the capability of correcting
		// a role's attributes: the annotations name this role, so the user
		// asked about it.
		desired := &schemamodel.Database{
			Roles: []schemamodel.Role{{Name: "admin_user", Login: true, Superuser: true}},
		}
		database := &catalog.Database{
			RolesOutOfScope: []catalog.Role{{Name: "admin_user", Login: false, Superuser: false}},
		}
		diff := &difftypes.SchemaDiff{}

		compare.Roles(desired, database, diff, identifier.Semantics{}, compare.CoverageOf(desired, database))

		c.Assert(diff.RolesAdded, qt.HasLen, 0)
		c.Assert(diff.RolesModified, qt.HasLen, 1)
		c.Assert(diff.RolesModified[0].RoleName, qt.Equals, "admin_user")
		c.Assert(diff.RolesModified[0].Changes["login"], qt.Equals, "false -> true")
		c.Assert(diff.RolesModified[0].Changes["superuser"], qt.Equals, "false -> true")
	})

	t.Run("plans no alter for a role whose attributes the reader did not read", func(t *testing.T) {
		c := qt.New(t)
		// An executable provider names the roles out of its read's scope and
		// describes none of their attributes. Their zero values are not a
		// fact, so the role above it, read with the same zero values and no
		// marker, is the control: comparing them plans an ALTER ROLE for
		// every attribute the desired role sets.
		desired := &schemamodel.Database{
			Roles: []schemamodel.Role{{Name: "admin_user", Login: true, Superuser: true}},
		}
		database := &catalog.Database{
			RolesOutOfScope: []catalog.Role{{Name: "admin_user", AttributesUnknown: true}},
		}
		diff := &difftypes.SchemaDiff{}

		compare.Roles(desired, database, diff, identifier.Semantics{}, compare.CoverageOf(desired, database))

		c.Assert(diff.RolesAdded, qt.HasLen, 0)
		c.Assert(diff.RolesModified, qt.HasLen, 0)
		c.Assert(diff.Matched.Roles, qt.Equals, 1)
	})

	t.Run("a described role is compared, and an unrelated out-of-scope name changes nothing", func(t *testing.T) {
		c := qt.New(t)
		desired := &schemamodel.Database{
			Roles: []schemamodel.Role{{Name: "app_user", Login: true}},
		}
		database := &catalog.Database{
			Roles:           []catalog.Role{{Name: "app_user", Login: true}},
			RolesOutOfScope: []catalog.Role{{Name: "other_tenant_user", Login: true}},
		}
		diff := &difftypes.SchemaDiff{}

		compare.Roles(desired, database, diff, identifier.Semantics{}, compare.CoverageOf(desired, database))

		c.Assert(diff.RolesAdded, qt.HasLen, 0)
		c.Assert(diff.RolesModified, qt.HasLen, 0)
		c.Assert(diff.RolesRemoved, qt.HasLen, 0)
	})

	t.Run("a described role wins over the same name out of scope", func(t *testing.T) {
		c := qt.New(t)
		// The same NAME in both lists, which is the only shape that can show
		// which one the comparison reads. A PostgreSQL reader's two lists are
		// disjoint, so this decides nothing there; it decides for every other
		// producer of a Database, and the attributes have to come from the
		// description rather than from whichever loop happens to run last.
		// The out-of-scope copy is stale on every attribute, so reading it
		// would plan an ALTER ROLE that changes nothing back.
		desired := &schemamodel.Database{
			Roles: []schemamodel.Role{{Name: "app_user", Login: true, CreateDB: true}},
		}
		database := &catalog.Database{
			Roles:           []catalog.Role{{Name: "app_user", Login: true, CreateDB: true}},
			RolesOutOfScope: []catalog.Role{{Name: "app_user", Login: false, CreateDB: false}},
		}
		diff := &difftypes.SchemaDiff{}

		compare.Roles(desired, database, diff, identifier.Semantics{}, compare.CoverageOf(desired, database))

		c.Assert(diff.RolesAdded, qt.HasLen, 0)
		c.Assert(diff.RolesRemoved, qt.HasLen, 0)
		c.Assert(diff.RolesModified, qt.HasLen, 0)
	})
}

func TestRolesAnswerIsTheSameWhicheverListTheRoleWasReadInto(t *testing.T) {
	c := qt.New(t)

	// The opt-in that puts the removed capability back
	// ([ptah.run/internal/rolescope.DescribeAllEnvVar]) changes which
	// list a role arrives in: with it set, the PostgreSQL reader describes
	// every role it manages and RolesOutOfScope is empty. That must not change
	// a single planned statement, and this is where the property is decided.
	//
	// So the two shapes below carry the SAME roles and differ only in the list
	// they arrived in, and the comparison is asserted to be identical. Without
	// it, an operator who turned the variable on to copy a cluster's roles
	// could get a different migration plan for the same two databases, which
	// would make the escape hatch a second behavior rather than a fuller read.
	desired := &schemamodel.Database{
		Roles: []schemamodel.Role{
			{Name: "app_user", Login: true},
			{Name: "scoped_out", Login: true, CreateDB: true},
			{Name: "nowhere_at_all", Login: true},
		},
	}
	scoped := &catalog.Database{
		Roles: []catalog.Role{{Name: "app_user", Login: true}},
		RolesOutOfScope: []catalog.Role{
			{Name: "scoped_out", Login: true},
			{Name: "other_tenant_user", Login: true},
		},
	}
	described := &catalog.Database{
		Roles: []catalog.Role{
			{Name: "app_user", Login: true},
			{Name: "other_tenant_user", Login: true},
			{Name: "scoped_out", Login: true},
		},
	}

	scopedDiff := &difftypes.SchemaDiff{}
	compare.Roles(desired, scoped, scopedDiff, identifier.Semantics{}, compare.CoverageOf(desired, scoped))
	describedDiff := &difftypes.SchemaDiff{}
	compare.Roles(desired, described, describedDiff, identifier.Semantics{}, compare.CoverageOf(desired, described))

	c.Assert(scopedDiff.RolesAdded.Names(), qt.DeepEquals, []string{"nowhere_at_all"})
	c.Assert(scopedDiff.RolesModified, qt.HasLen, 1)
	c.Assert(scopedDiff.RolesModified[0].RoleName, qt.Equals, "scoped_out")
	c.Assert(describedDiff, qt.DeepEquals, scopedDiff,
		qt.Commentf("describing a role instead of carrying it out of scope changed the plan"))
}

func TestRolesReservedNameIsRefusedBeforeThisComparisonRunsAtAll(t *testing.T) {
	c := qt.New(t)

	// This is what TestRolesReservedNameIsNotComparedAgainstAnything pinned as
	// a known gap, rewritten now that stokaro/ptah#1312 closed it. The behavior
	// asserted below is UNCHANGED, and deliberately so: the gap was never in
	// this function, and moving the refusal into it would give the comparator
	// an error return every caller would have to plumb.
	//
	// Roles and RolesOutOfScope partition the roles Ptah MANAGES, not the
	// cluster's role set: a PostgreSQL reader excludes the reserved pg_ roles
	// and the bootstrap superuser from both reads, in either direction. So a
	// reserved name reaching this comparison is compared against nothing and
	// reads as absent, which is exactly why the declaration has to be refused
	// before it gets here rather than repaired once it has.
	//
	// The refusal lives at the two surfaces that accept a desired schema and
	// can return an error -- schemadiff.CompareWithDatabaseInfo on the compare
	// path, and the renderer validation phase migration/planner runs before it
	// emits any node on the generate path. See
	// schemadiff.TestCompareWithDatabaseInfoRefusesAReservedRole and
	// renderer.TestGetOrderedCreateStatementsRefusesAReservedRole.
	//
	// The second assertion is what keeps this from becoming decorative: every
	// name this comparison would read as absent is a name pgreservedrole.Is
	// recognizes, so there is no reserved spelling that slips past the refusal
	// and lands here.
	desired := &schemamodel.Database{
		Roles: []schemamodel.Role{
			{Name: "postgres", Login: true, Superuser: true},
			{Name: "pg_monitor"},
			{Name: "app_user", Login: true},
		},
	}
	database := &catalog.Database{
		Roles:           []catalog.Role{{Name: "app_user", Login: true}},
		RolesOutOfScope: []catalog.Role{{Name: "other_tenant_user", Login: true}},
	}
	diff := &difftypes.SchemaDiff{}

	compare.Roles(desired, database, diff, identifier.Semantics{}, compare.CoverageOf(desired, database))

	c.Assert(diff.RolesAdded.Names(), qt.DeepEquals, []string{"pg_monitor", "postgres"},
		qt.Commentf("reserved names are in neither database list, so they read as absent"))
	c.Assert(diff.RolesModified, qt.HasLen, 0)
	for _, role := range diff.RolesAdded {
		c.Assert(pgreservedrole.Is(role.Name), qt.IsTrue,
			qt.Commentf("%q read as absent but the refusal would not have caught it", role.Name))
	}
	c.Assert(pgreservedrole.ValidateDeclared("postgres", desired.Roles), qt.IsNotNil,
		qt.Commentf("the desired schema this comparison received should never have reached it"))
}

func TestRoleDefinitionsComparison(t *testing.T) {
	t.Run("no differences", func(t *testing.T) {
		c := qt.New(t)
		desired := schemamodel.Role{
			Name:        "test_role",
			Login:       true,
			Superuser:   false,
			CreateDB:    true,
			CreateRole:  false,
			Inherit:     true,
			Replication: false,
		}
		database := catalog.Role{
			Name:        "test_role",
			Login:       true,
			Superuser:   false,
			CreateDB:    true,
			CreateRole:  false,
			Inherit:     true,
			Replication: false,
		}

		diff := compare.RoleDefinitions(desired, database)

		c.Assert(diff.RoleName, qt.Equals, "test_role")
		c.Assert(diff.Changes, qt.HasLen, 0)
	})

	t.Run("all attributes different", func(t *testing.T) {
		c := qt.New(t)
		desired := schemamodel.Role{
			Name:        "test_role",
			Login:       true,
			Password:    "encrypted_password",
			Superuser:   true,
			CreateDB:    true,
			CreateRole:  true,
			Inherit:     false,
			Replication: true,
		}
		database := catalog.Role{
			Name:          "test_role",
			Login:         false,
			Superuser:     false,
			CreateDB:      false,
			CreateRole:    false,
			Inherit:       true,
			Replication:   false,
			PasswordState: catalog.RolePasswordAbsent,
		}

		diff := compare.RoleDefinitions(desired, database)

		c.Assert(diff.RoleName, qt.Equals, "test_role")
		c.Assert(diff.Changes, qt.HasLen, 7)
		c.Assert(diff.Changes["login"], qt.Equals, "false -> true")
		c.Assert(diff.Changes["password"], qt.Equals, "password_update_required")
		c.Assert(diff.Changes["superuser"], qt.Equals, "false -> true")
		c.Assert(diff.Changes["createdb"], qt.Equals, "false -> true")
		c.Assert(diff.Changes["createrole"], qt.Equals, "false -> true")
		c.Assert(diff.Changes["inherit"], qt.Equals, "true -> false")
		c.Assert(diff.Changes["replication"], qt.Equals, "false -> true")
	})

	t.Run("only login changed", func(t *testing.T) {
		c := qt.New(t)
		desired := schemamodel.Role{
			Name:  "test_role",
			Login: true,
		}
		database := catalog.Role{
			Name:  "test_role",
			Login: false,
		}

		diff := compare.RoleDefinitions(desired, database)

		c.Assert(diff.RoleName, qt.Equals, "test_role")
		c.Assert(diff.Changes, qt.HasLen, 1)
		c.Assert(diff.Changes["login"], qt.Equals, "false -> true")
	})

	t.Run("password handling", func(t *testing.T) {
		c := qt.New(t)
		desired := schemamodel.Role{
			Name:     "test_role",
			Password: "new_password",
		}
		database := catalog.Role{
			Name:          "test_role",
			PasswordState: catalog.RolePasswordAbsent,
		}

		diff := compare.RoleDefinitions(desired, database)

		c.Assert(diff.RoleName, qt.Equals, "test_role")
		c.Assert(diff.Changes, qt.HasLen, 1)
		c.Assert(diff.Changes["password"], qt.Equals, "password_update_required")
	})

	t.Run("unknown password presence does not infer an update", func(t *testing.T) {
		c := qt.New(t)
		desired := schemamodel.Role{
			Name:     "test_role",
			Password: "new_password",
		}
		database := catalog.Role{
			Name:          "test_role",
			PasswordState: catalog.RolePasswordUnknown,
		}

		diff := compare.RoleDefinitions(desired, database)

		c.Assert(diff.RoleName, qt.Equals, "test_role")
		c.Assert(diff.Changes, qt.HasLen, 0)
	})

	t.Run("no password change when target has no password", func(t *testing.T) {
		c := qt.New(t)
		desired := schemamodel.Role{
			Name:     "test_role",
			Password: "", // No password in target
		}
		database := catalog.Role{
			Name:          "test_role",
			PasswordState: catalog.RolePasswordPresent,
		}

		diff := compare.RoleDefinitions(desired, database)

		c.Assert(diff.RoleName, qt.Equals, "test_role")
		c.Assert(diff.Changes, qt.HasLen, 0) // No password change detected
	})
}

func TestGrantsComparison(t *testing.T) {
	t.Run("adds table and schema grants", func(t *testing.T) {
		c := qt.New(t)
		desired := &schemamodel.Database{
			Roles: []schemamodel.Role{{Name: "app_role"}},
			Grants: []schemamodel.Grant{
				{Role: "app_role", Privileges: []string{"SELECT", "INSERT"}, OnTable: "users"},
				{Role: "app_role", Privileges: []string{"USAGE"}, OnSchema: "public"},
			},
		}
		database := &catalog.Database{}
		diff := &difftypes.SchemaDiff{}

		on(c, platform.Postgres).grants(desired, database, diff)

		c.Assert(diff.GrantsAdded, qt.DeepEquals, []difftypes.GrantRef{
			{Role: "app_role", Privilege: "USAGE", ObjectType: "SCHEMA", ObjectName: "public"},
			{Role: "app_role", Privilege: "INSERT", ObjectType: "TABLE", ObjectName: "users"},
			{Role: "app_role", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "users"},
		})
		c.Assert(diff.GrantsRemoved, qt.HasLen, 0)
	})

	t.Run("matches PostgreSQL row per privilege introspection", func(t *testing.T) {
		c := qt.New(t)
		desired := &schemamodel.Database{
			Roles: []schemamodel.Role{{Name: "app_role"}},
			Grants: []schemamodel.Grant{
				{Role: "app_role", Privileges: []string{"select", "insert"}, OnTable: "public.users"},
			},
		}
		database := &catalog.Database{
			Grants: []catalog.Grant{
				{Role: "app_role", Privilege: "INSERT", ObjectType: "TABLE", Schema: "public", ObjectName: "users"},
				{Role: "app_role", Privilege: "SELECT", ObjectType: "TABLE", Schema: "public", ObjectName: "users"},
			},
		}
		diff := &difftypes.SchemaDiff{}

		on(c, platform.Postgres).grants(desired, database, diff)

		c.Assert(diff.GrantsAdded, qt.HasLen, 0)
		c.Assert(diff.GrantsRemoved, qt.HasLen, 0)
	})

	t.Run("removes grants only for managed roles", func(t *testing.T) {
		c := qt.New(t)
		desired := &schemamodel.Database{
			Roles:  []schemamodel.Role{{Name: "app_role"}},
			Grants: []schemamodel.Grant{{Role: "app_role", Privileges: []string{"SELECT"}, OnTable: "users"}},
		}
		database := &catalog.Database{
			Grants: []catalog.Grant{
				{Role: "app_role", Privilege: "DELETE", ObjectType: "TABLE", ObjectName: "users"},
				{Role: "external_role", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "users"},
			},
		}
		diff := &difftypes.SchemaDiff{}

		on(c, platform.Postgres).grants(desired, database, diff)

		c.Assert(diff.GrantsRemoved, qt.DeepEquals, []difftypes.GrantRef{
			{Role: "app_role", Privilege: "DELETE", ObjectType: "TABLE", ObjectName: "users"},
		})
		c.Assert(diff.GrantOptionsRevoked, qt.HasLen, 0)
	})

	t.Run("matches explicit grants to external roles without revoking their other privileges", func(t *testing.T) {
		c := qt.New(t)
		desired := &schemamodel.Database{
			Grants: []schemamodel.Grant{{Role: "external_role", Privileges: []string{"SELECT"}, OnTable: "users"}},
		}
		database := &catalog.Database{
			Grants: []catalog.Grant{
				{Role: "external_role", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "users"},
				{Role: "external_role", Privilege: "DELETE", ObjectType: "TABLE", ObjectName: "users"},
			},
		}
		diff := &difftypes.SchemaDiff{}

		on(c, platform.Postgres).grants(desired, database, diff)

		c.Assert(diff.GrantsAdded, qt.HasLen, 0)
		c.Assert(diff.GrantsRemoved, qt.HasLen, 0)
	})

	t.Run("downgrades grant option without revoking the privilege", func(t *testing.T) {
		c := qt.New(t)
		desired := &schemamodel.Database{
			Roles:  []schemamodel.Role{{Name: "app_role"}},
			Grants: []schemamodel.Grant{{Role: "app_role", Privileges: []string{"SELECT"}, OnTable: "users"}},
		}
		database := &catalog.Database{
			Grants: []catalog.Grant{
				{Role: "app_role", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "users", WithOption: true},
			},
		}
		diff := &difftypes.SchemaDiff{}

		on(c, platform.Postgres).grants(desired, database, diff)

		c.Assert(diff.GrantsAdded, qt.HasLen, 0)
		c.Assert(diff.GrantsRemoved, qt.HasLen, 0)
		c.Assert(diff.GrantOptionsRevoked, qt.DeepEquals, []difftypes.GrantRef{
			{Role: "app_role", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "users", WithOption: true},
		})
	})

	t.Run("upgrades grant option without re-adding the privilege", func(t *testing.T) {
		c := qt.New(t)
		desired := &schemamodel.Database{
			Roles: []schemamodel.Role{{Name: "app_role"}},
			Grants: []schemamodel.Grant{
				{Role: "app_role", Privileges: []string{"SELECT"}, OnTable: "users", WithOption: true},
			},
		}
		database := &catalog.Database{
			Grants: []catalog.Grant{
				{Role: "app_role", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "users"},
			},
		}
		diff := &difftypes.SchemaDiff{}

		on(c, platform.Postgres).grants(desired, database, diff)

		c.Assert(diff.GrantsAdded, qt.HasLen, 0)
		c.Assert(diff.GrantsRemoved, qt.HasLen, 0)
		c.Assert(diff.GrantOptionsAdded, qt.DeepEquals, []difftypes.GrantRef{
			{Role: "app_role", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "users", WithOption: true},
		})
		c.Assert(diff.GrantOptionsRevoked, qt.HasLen, 0)
	})

	t.Run("removing a grant with grant option still revokes the full privilege", func(t *testing.T) {
		c := qt.New(t)
		desired := &schemamodel.Database{Roles: []schemamodel.Role{{Name: "app_role"}}}
		database := &catalog.Database{
			Grants: []catalog.Grant{
				{Role: "app_role", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "users", WithOption: true},
			},
		}
		diff := &difftypes.SchemaDiff{}

		on(c, platform.Postgres).grants(desired, database, diff)

		c.Assert(diff.GrantsAdded, qt.HasLen, 0)
		c.Assert(diff.GrantsRemoved, qt.DeepEquals, []difftypes.GrantRef{
			{Role: "app_role", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "users", WithOption: true},
		})
		c.Assert(diff.GrantOptionsRevoked, qt.HasLen, 0)
	})
}
