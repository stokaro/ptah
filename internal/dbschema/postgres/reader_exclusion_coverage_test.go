package postgres_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/postgres"
)

// TestReadSchemaContext_ExclusionCoverage records that the read looked at every
// EXCLUDE constraint, on a server that may hold one and on CockroachDB, which
// holds none. Without the record a comparison could not plan the drop of one,
// and an HCL export would report a gap.
func TestReadSchemaContext_ExclusionCoverage(t *testing.T) {
	for _, dialect := range []string{platform.Postgres, platform.CockroachDB} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(c, emptyCatalog)
			reader := postgres.NewPostgreSQLWireReaderWithCapabilities(db.SQL, "public", dialect,
				capability.Postgres16().With(capability.RoleManagement, false).With(capability.RoleMembership, false).With(capability.RoleMembershipAdmin, false).With(capability.RoleMembershipInheritSet, false))

			database, err := reader.ReadSchemaContext(c.Context())

			c.Assert(err, qt.IsNil)
			records := database.FeatureCoverage.SelectKinds([]schemaext.Kind{pgtable.ExclusionKind}).KindRecords()
			c.Assert(records, qt.HasLen, 1)
			c.Assert(records[0].Knowledge.Unscoped().State, qt.Equals, schemaext.Complete)
		})
	}
}

// emptyCatalog answers every query with no rows, except the one probe the
// reader scans a single row from.
func emptyCatalog(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	if strings.Contains(query, "p.proname = 'pg_relation_size'") {
		return dbtest.QueryResult{Columns: []string{"exists"}, Rows: [][]driver.Value{{true}}}, nil
	}
	return dbtest.QueryResult{}, nil
}
