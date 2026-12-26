package postgres_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/postgres"
)

// TestServices_GuardAFailedIndexBuild names the servers whose failed build
// leaves an index that holds its name and enforces nothing: a migration is not
// recorded over one there. CockroachDB takes such an index away itself.
func TestServices_GuardAFailedIndexBuild(t *testing.T) {
	for _, test := range []struct {
		name     string
		services migratorext.Services
		guarded  bool
	}{
		{name: "PostgreSQL", services: postgres.Postgres(), guarded: true},
		{name: "YugabyteDB", services: postgres.YugabyteDB(), guarded: true},
		{name: "CockroachDB", services: postgres.CockroachDB()},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.services.Indexes != nil, qt.Equals, test.guarded)
		})
	}
}
