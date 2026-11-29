package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

// TestGrantsWithOptions_LeavesAGrantOnAnUndescribedObject is a privilege on
// an Oracle package a role the declaration creates holds. No declaration can
// create a package, so leaving the grant out says nothing about it, and it is
// not removed, on the --from side of two server reads either. A grant on a
// table beside it, which the declaration could have named, is removed.
func TestGrantsWithOptions_LeavesAGrantOnAnUndescribedObject(t *testing.T) {
	for _, complete := range []bool{false, true} {
		c := qt.New(t)
		diff := &difftypes.SchemaDiff{}
		desired := &schemamodel.Database{Roles: []schemamodel.Role{{Name: "READER"}}}
		database := &catalog.Database{
			Roles: []catalog.Role{{Name: "READER"}},
			Grants: []catalog.Grant{
				{Role: "READER", Privilege: "EXECUTE", ObjectType: "TABLE", ObjectName: "PK", UndescribedObject: true},
				{Role: "READER", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "T1"},
			},
		}

		compare.GrantsWithOptions(desired, database, diff, identifier.ForDialect("oracle"), compare.GrantOptions{DesiredComplete: complete})

		c.Assert(diff.GrantsRemoved, qt.DeepEquals, []difftypes.GrantRef{
			{Role: "READER", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "T1"},
		}, qt.Commentf("desired complete: %t", complete))
	}
}

// TestGrantsWithOptions_AGrantOnAnUndescribedObjectSatisfiesADeclaredGrant is
// `GRANT EXECUTE ON pkg TO READER` declared and held already. It is not
// planned again, and only the privilege the role lacks is.
func TestGrantsWithOptions_AGrantOnAnUndescribedObjectSatisfiesADeclaredGrant(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{}
	desired := &schemamodel.Database{
		Roles:  []schemamodel.Role{{Name: "READER"}},
		Grants: []schemamodel.Grant{{Role: "READER", Privileges: []string{"EXECUTE", "DEBUG"}, OnTable: "PK"}},
	}
	database := &catalog.Database{
		Roles: []catalog.Role{{Name: "READER"}},
		Grants: []catalog.Grant{
			{Role: "READER", Privilege: "EXECUTE", ObjectType: "TABLE", ObjectName: "PK", UndescribedObject: true},
		},
	}

	compare.GrantsWithOptions(desired, database, diff, identifier.ForDialect("oracle"), compare.GrantOptions{})

	c.Assert(diff.GrantsAdded, qt.DeepEquals, []difftypes.GrantRef{
		{Role: "READER", Privilege: "DEBUG", ObjectType: "TABLE", ObjectName: "PK"},
	})
	c.Assert(diff.GrantsRemoved, qt.HasLen, 0)
}

// TestGrantsWithOptions_ARevokeReachesAGrantOnAnUndescribedObject is a
// declared `REVOKE EXECUTE ON pkg FROM READER` of a privilege the role holds.
// The declaration names the grant, so the revoke is planned.
func TestGrantsWithOptions_ARevokeReachesAGrantOnAnUndescribedObject(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{}
	desired := &schemamodel.Database{
		Roles:         []schemamodel.Role{{Name: "READER"}},
		RevokedGrants: []schemamodel.Grant{{Role: "READER", Privileges: []string{"EXECUTE"}, OnTable: "PK"}},
	}
	database := &catalog.Database{
		Roles: []catalog.Role{{Name: "READER"}},
		Grants: []catalog.Grant{
			{Role: "READER", Privilege: "EXECUTE", ObjectType: "TABLE", ObjectName: "PK", UndescribedObject: true},
		},
	}

	compare.GrantsWithOptions(desired, database, diff, identifier.ForDialect("oracle"), compare.GrantOptions{})

	c.Assert(diff.GrantsRemoved, qt.DeepEquals, []difftypes.GrantRef{
		{Role: "READER", Privilege: "EXECUTE", ObjectType: "TABLE", ObjectName: "PK"},
	})
}
