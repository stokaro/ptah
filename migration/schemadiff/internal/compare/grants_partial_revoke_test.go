package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/clickhouserbac"
	"ptah.run/migration/schemadiff/internal/compare"
)

// The semantics argument is not incidental: the plain [compare.Grants] entry
// point resolves no default schema, so a declared bare `orders` and a catalog's
// `public.orders` are two grants there. Using it would have this test measuring
// stokaro/ptah#1232 rather than the partial revoke.
//
// TestGrants_APartialRevokeIsNotAGrantToRevoke pins that a row which SUBTRACTS
// a privilege is not compared as one that grants it.
//
// ClickHouse produces such a row for a partial revoke and SQL Server for a
// DENY. Entering it in the removal map turns it into a REVOKE of a privilege
// the role already does not hold -- which does not narrow anything, and on SQL
// Server removes the exception the DBA put there.
//
// internal/convert/dbschematogo has skipped these rows since ClickHouse's
// reader produced the first one. This comparator did not, and the gap stayed
// unreachable only because clickhouserbac.ValidateLive refuses a managed role
// carrying one before the comparison runs (stokaro/ptah#1698).
func TestGrants_APartialRevokeIsNotAGrantToRevoke(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{
		Roles:  []schemamodel.Role{{Name: "reporting"}},
		Grants: []schemamodel.Grant{{Role: "reporting", Privileges: []string{"SELECT"}, OnTable: "orders"}},
	}
	database := &catalog.Database{
		Roles: []catalog.Role{{Name: "reporting"}},
		Grants: []catalog.Grant{
			{Role: "reporting", Privilege: "SELECT", ObjectType: "TABLE", Schema: "public", ObjectName: "orders"},
			{
				Role: "reporting", Privilege: "DELETE", ObjectType: "TABLE",
				Schema: "public", ObjectName: "orders", IsPartialRevoke: true,
			},
		},
	}
	diff := &difftypes.SchemaDiff{}

	compare.GrantsWithSemantics(desired, database, diff, identifier.ForDialect("postgres"))

	c.Assert(diff.GrantsRemoved, qt.HasLen, 0)
}

// TestGrants_APlainGrantIsStillRevoked is the control. A comparator that
// skipped every database row would satisfy the row above and would never
// revoke anything.
func TestGrants_APlainGrantIsStillRevoked(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{Roles: []schemamodel.Role{{Name: "reporting"}}}
	database := &catalog.Database{
		Roles: []catalog.Role{{Name: "reporting"}},
		Grants: []catalog.Grant{
			{Role: "reporting", Privilege: "DELETE", ObjectType: "TABLE", Schema: "public", ObjectName: "orders"},
		},
	}
	diff := &difftypes.SchemaDiff{}

	compare.GrantsWithSemantics(desired, database, diff, identifier.ForDialect("postgres"))

	c.Assert(diff.GrantsRemoved, qt.HasLen, 1)
	c.Assert(diff.GrantsRemoved[0].Privilege, qt.Equals, "DELETE")
}

// TestGrants_APartialRevokeDoesNotSatisfyADeclaration is the other half: a row
// saying the role LOST a privilege must not make a declaration asking for that
// privilege look already satisfied.
func TestGrants_APartialRevokeDoesNotSatisfyADeclaration(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{
		Roles:  []schemamodel.Role{{Name: "reporting"}},
		Grants: []schemamodel.Grant{{Role: "reporting", Privileges: []string{"DELETE"}, OnTable: "orders"}},
	}
	database := &catalog.Database{
		Roles: []catalog.Role{{Name: "reporting"}},
		Grants: []catalog.Grant{{
			Role: "reporting", Privilege: "DELETE", ObjectType: "TABLE",
			Schema: "public", ObjectName: "orders", IsPartialRevoke: true,
		}},
	}
	diff := &difftypes.SchemaDiff{}

	compare.GrantsWithSemantics(desired, database, diff, identifier.ForDialect("postgres"))

	c.Assert(diff.GrantsAdded, qt.HasLen, 1)
	c.Assert(diff.GrantsAdded[0].Privilege, qt.Equals, "DELETE")
}

func TestClickHouseGrantAliases(t *testing.T) {
	c := qt.New(t)
	grant := schemamodel.Grant{Role: "app", OnTable: "shop.events", Privileges: []string{"UPDATE", "DELETE"}}
	current := &catalog.Database{
		Roles: []catalog.Role{{Name: "app"}},
		Grants: []catalog.Grant{
			{Role: "app", Privilege: "ALTER UPDATE", ObjectType: "TABLE", Schema: "shop", ObjectName: "events"},
			{Role: "app", Privilege: "ALTER DELETE", ObjectType: "TABLE", Schema: "shop", ObjectName: "events"},
		},
	}
	run := func(desired *schemamodel.Database) *difftypes.SchemaDiff {
		diff := &difftypes.SchemaDiff{}
		compare.GrantsWithSemantics(clickhouserbac.ForComparison("clickhouse", desired), current, diff, identifier.ForDialect("clickhouse"))
		return diff
	}
	diff := run(&schemamodel.Database{Roles: []schemamodel.Role{{Name: "app"}}, Grants: []schemamodel.Grant{grant}})
	c.Assert(diff.GrantsAdded, qt.HasLen, 0)
	c.Assert(diff.GrantsRemoved, qt.HasLen, 0)
	revoke := run(&schemamodel.Database{RevokedGrants: []schemamodel.Grant{grant}})
	c.Assert(revoke.GrantsRemoved, qt.HasLen, 2)
	c.Assert(grant.Privileges, qt.DeepEquals, []string{"UPDATE", "DELETE"})
}

// The server returns the canonical name for these aliases, including
// UNFREEZE, which grants the complete ALTER FREEZE PARTITION privilege.
func TestClickHouseSingleWordPrivileges(t *testing.T) {
	for _, test := range []struct{ alias, stored string }{
		{"INDEX", "ALTER INDEX"},
		{"CONSTRAINT", "ALTER CONSTRAINT"},
		{"PROJECTION", "ALTER PROJECTION"},
		{"STATISTIC", "ALTER STATISTICS"},
		{"UNFREEZE", "ALTER FREEZE PARTITION"},
	} {
		t.Run(test.alias, func(t *testing.T) {
			c := qt.New(t)
			declared := schemamodel.Grant{Role: "app", OnTable: "shop.events", Privileges: []string{test.alias}}
			live := &catalog.Database{Roles: []catalog.Role{{Name: "app"}}, Grants: []catalog.Grant{{Role: "app", Privilege: test.stored, ObjectType: "TABLE", Schema: "shop", ObjectName: "events"}}}
			desired := &schemamodel.Database{Roles: []schemamodel.Role{{Name: "app"}}, Grants: []schemamodel.Grant{declared}}
			diff := &difftypes.SchemaDiff{}
			compare.GrantsWithSemantics(clickhouserbac.ForComparison("clickhouse", desired), live, diff, identifier.ForDialect("clickhouse"))
			c.Assert(diff.GrantsAdded, qt.HasLen, 0)
			c.Assert(diff.GrantsRemoved, qt.HasLen, 0)
			revoke := &schemamodel.Database{RevokedGrants: []schemamodel.Grant{declared}}
			removal := &difftypes.SchemaDiff{}
			compare.GrantsWithSemantics(clickhouserbac.ForComparison("clickhouse", revoke), live, removal, identifier.ForDialect("clickhouse"))
			c.Assert(removal.GrantsRemoved, qt.HasLen, 1)
			c.Assert(removal.GrantsRemoved[0].Privilege, qt.Equals, test.stored)
		})
	}
}
