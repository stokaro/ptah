package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// grantsT1ToPublic is a schema that creates t1 and grants SELECT on it to
// PUBLIC, with revoked as its declared revokes.
func grantsT1ToPublic(revoked ...schemamodel.Grant) *schemamodel.Database {
	return &schemamodel.Database{
		Tables:        []schemamodel.Table{{StructName: "T1", Name: "t1"}},
		Fields:        []schemamodel.Field{{StructName: "T1", Name: "id", Type: "INT", Primary: true}},
		Grants:        []schemamodel.Grant{{Role: "PUBLIC", Privileges: []string{"SELECT"}, OnTable: "t1"}},
		RevokedGrants: revoked,
	}
}

// TestCompareWithDatabaseInfoRefusesAGrantToPublic_FailurePath wires the
// refusal of a grant to PUBLIC into the comparison entry point on MySQL,
// where the database holds no role named PUBLIC in capitals. Beside a revoke
// on t1 from another role, the refusal is about PUBLIC, not about a cover
// PUBLIC would give every account.
func TestCompareWithDatabaseInfoRefusesAGrantToPublic_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		desired *schemamodel.Database
	}{
		{name: "a grant", desired: grantsT1ToPublic()},
		{
			name:    "a grant beside a revoke from another role",
			desired: grantsT1ToPublic(schemamodel.Grant{Role: "reader", Privileges: []string{"SELECT"}, OnTable: "t1"}),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := &catalog.Database{Roles: []catalog.Role{{Name: "public"}}, WideGrants: make([]catalog.WideGrant, 0)}

			diff, err := schemadiff.CompareWithDatabaseInfo(
				t.Context(), test.desired, database, catalog.ServerInfo{Dialect: "mysql"}, nil, must.Must(builtin.New()),
			)

			c.Assert(err, qt.ErrorMatches, `the schema grants SELECT on TABLE t1 to PUBLIC, and mysql has no PUBLIC role that every account holds: .*`)
			c.Assert(diff, qt.IsNil)
		})
	}
}

// TestCompareWithDatabaseInfoRefusesAGrantToPublic_HappyPath plans the grant
// to PUBLIC where the database holds a role of that name, and on MariaDB,
// where PUBLIC is every account's grantee.
func TestCompareWithDatabaseInfoRefusesAGrantToPublic_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		database *catalog.Database
	}{
		{name: "a role named PUBLIC on MySQL", dialect: "mysql", database: &catalog.Database{Roles: []catalog.Role{{Name: "PUBLIC"}}}},
		{name: "MariaDB", dialect: "mariadb", database: &catalog.Database{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDatabaseInfo(
				t.Context(), grantsT1ToPublic(), test.database, catalog.ServerInfo{Dialect: test.dialect}, nil, must.Must(builtin.New()),
			)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.GrantsAdded, qt.HasLen, 1)
			c.Assert(diff.GrantsAdded[0].Role, qt.Equals, "PUBLIC")
		})
	}
}
