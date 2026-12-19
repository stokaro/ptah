package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/migration/schemadiff/internal/compare"
)

// describedRoles is a read that describes a superuser and a role that is not
// one, leaves a superuser and a role that is not one out of its description,
// and names a role whose attributes it did not read.
func describedRoles() *catalog.Database {
	return &catalog.Database{
		Roles: []catalog.Role{{Name: "keeper", Superuser: true}, {Name: "replicator"}},
		RolesOutOfScope: []catalog.Role{
			{Name: "excluded_keeper", Superuser: true}, {Name: "excluded_replicator"},
			{Name: "unread", AttributesUnknown: true},
		},
	}
}

// TestCurrentSuperuser_HappyPath pins which roles a comparison says are
// superusers, for a plan that gives a rebuilt publication back to its owner.
// PostgreSQL, the one target that manages the owner of a publication, carries
// every role the read describes, those out of the description too, and no
// role whose attributes the read did not establish. Any other target carries
// nothing, as does a read that describes no role.
func TestCurrentSuperuser_HappyPath(t *testing.T) {
	described := map[string]bool{"keeper": true, "replicator": false, "excluded_keeper": true, "excluded_replicator": false}
	tests := []struct {
		name, target string
		database     *catalog.Database
		want         map[string]bool
	}{
		{name: "PostgreSQL", target: platform.Postgres, database: describedRoles(), want: described},
		{name: "a spelling PostgreSQL folds", target: "postgresql", database: describedRoles(), want: described},
		{name: "a read that describes no role", target: platform.Postgres, database: &catalog.Database{}},
		{name: "no read", target: platform.Postgres},
		{name: "CockroachDB, which has no publication", target: platform.CockroachDB, database: describedRoles()},
		{name: "YugabyteDB, whose publications Ptah does not model", target: platform.YugabyteDB, database: describedRoles()},
		{name: "a name no descriptor describes, as a provider's engine is", target: "no-such-engine", database: describedRoles()},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := compare.CurrentSuperuser(test.database, test.target)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}
