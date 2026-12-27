package postgres

// White-box testing required: the projection and the reading of who may use an
// enum have no exported entry of their own, and an exported read answers two
// dozen queries.

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// TestEnumAccess reads what the enum query projects: nothing where the server
// was not asked, the owner alone, and the roles that hold USAGE.
func TestEnumAccess(t *testing.T) {
	tests := []struct {
		name, text string
		want       *catalog.TypeAccess
	}{
		{name: "not asked"},
		{name: "an owner this connection cannot give a type to", text: `{"owner": "app", "owner_withheld": true, "changed": false, "usage": null}`,
			want: &catalog.TypeAccess{Owner: "app", OwnerWithheld: true}},
		{name: "privileges nobody changed", text: `{"owner": "app", "changed": false, "usage": null}`, want: &catalog.TypeAccess{Owner: "app"}},
		{name: "granted privileges", text: `{"owner": "app", "changed": true, "usage": [{"grantee": "", "grantable": false}, {"grantee": "Web", "grantable": true}]}`,
			want: &catalog.TypeAccess{Owner: "app", Changed: true, Usage: []catalog.TypeGrant{{}, {Grantee: "Web", Grantable: true}}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := enumAccess(test.text)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestEnumAccess_FailurePath keeps a text the query cannot have written from
// reading as a type nobody owns.
func TestEnumAccess_FailurePath(t *testing.T) {
	c := qt.New(t)

	got, err := enumAccess("app")

	c.Assert(err, qt.ErrorMatches, "read who may use the type: .*")
	c.Assert(got, qt.IsNil)
}

// TestEnumAccessExpr asks each server for what its catalog holds. To give a type
// to another role takes the SET option of the membership where the server has
// it, and only a PostgreSQL superuser needs no CREATE for the owner.
func TestEnumAccessExpr(t *testing.T) {
	tests := []struct {
		dialect string
		// wantPostgres reports a server with the ACL, the SET option and the
		// superuser of PostgreSQL.
		wantPostgres bool
	}{
		{dialect: platform.Postgres, wantPostgres: true},
		{dialect: platform.YugabyteDB, wantPostgres: true},
		{dialect: platform.CockroachDB},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			reader := NewPostgreSQLWireReaderWithCapabilities(nil, "public", test.dialect, capability.Postgres16())

			got := reader.enumAccessExpr()

			c.Assert(got, qt.Contains, "pg_get_userbyid(t.typowner)")
			c.Assert(got, qt.Contains, "has_schema_privilege(pg_get_userbyid(t.typowner)::text, n.oid, 'CREATE')")
			c.Assert(strings.Contains(got, "aclexplode"), qt.Equals, test.wantPostgres)
			c.Assert(strings.Contains(got, "THEN 'SET' ELSE 'MEMBER'"), qt.Equals, test.wantPostgres)
			c.Assert(strings.Contains(got, "rolsuper"), qt.Equals, test.wantPostgres)
		})
	}
}
