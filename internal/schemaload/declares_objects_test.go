package schemaload_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaload"
)

// A desired schema that holds one object of any kind declares objects, a
// grant the entities withhold included: SQL Server's DENY is one, and a
// comparison against a schema that declares only it is evidence.
func TestDeclaresObjects_HappyPath(t *testing.T) {
	grant := schemamodel.Grant{Privileges: []string{"SELECT"}, OnTable: "orders", Role: "reporting"}
	tests := []struct {
		name string
		db   *schemamodel.Database
	}{
		{name: "table", db: &schemamodel.Database{Tables: []schemamodel.Table{{Name: "orders"}}}},
		{name: "role", db: &schemamodel.Database{Roles: []schemamodel.Role{{Name: "reporting"}}}},
		{name: "grant", db: &schemamodel.Database{Grants: []schemamodel.Grant{grant}}},
		{name: "revoked grant", db: &schemamodel.Database{RevokedGrants: []schemamodel.Grant{grant}}},
		{name: "denied grant", db: &schemamodel.Database{DeniedGrants: []schemamodel.Grant{grant}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(schemaload.DeclaresObjects(test.db), qt.IsTrue)
		})
	}
}

// A nil schema and an empty one declare nothing, so a comparison against
// either reports every object of the database as removed.
func TestDeclaresObjects_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		db   *schemamodel.Database
	}{
		{name: "nil", db: nil},
		{name: "empty", db: &schemamodel.Database{}},
		{name: "dependencies only", db: &schemamodel.Database{Dependencies: map[string][]string{"orders": nil}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(schemaload.DeclaresObjects(test.db), qt.IsFalse)
		})
	}
}
