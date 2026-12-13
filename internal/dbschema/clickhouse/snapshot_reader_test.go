package clickhouse_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"

	"ptah.run/core/coverage"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/readscope"
)

// accessCatalogRefused answers the reader's queries for a MergeTree table,
// and a read of system.roles, system.grants or system.role_grants with code
// 497, which a user whose grants name only its database meets on 24.10 and
// 26.11.
func accessCatalogRefused(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	for _, table := range []string{"system.roles", "system.grants", "system.role_grants"} {
		if strings.Contains(query, "FROM "+table) {
			return dbtest.QueryResult{}, &clickhousedriver.Exception{Code: 497, Message: "Not enough privileges"}
		}
	}
	return settingsReaderQuery("MergeTree ORDER BY id")(query, args)
}

// A read written as a snapshot refuses a part the server would not let the
// account read, naming the part, the reason and the tables to grant SELECT
// on.
func TestSnapshotReadRefusesWhatTheAccountMayNotRead_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		handler dbtest.QueryHandler
		wantErr string
	}{
		{
			name:    "skipping indexes",
			handler: skippingIndexCatalogFails(&clickhousedriver.Exception{Code: 497, Message: "Not enough privileges"}),
			wantErr: `clickhouse: a snapshot of the database would leave out what the read could not establish: ` +
				`the skipping indexes \(the account may not read system.data_skipping_indices, so the skipping indexes are unknown; ` +
				`grant SELECT on system.data_skipping_indices to the connection's user\)`,
		},
		{
			name:    "roles and grants",
			handler: accessCatalogRefused,
			wantErr: `clickhouse: a snapshot of the database would leave out what the read could not establish: ` +
				`the roles, their grants and their memberships \(the account may not read the access catalog; ` +
				`grant SELECT on system.grants, system.roles and system.role_grants to the connection's user\)`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenOneConnection(t, test.handler)
			reader := clickhouse.NewClickHouseReaderWithCapabilities(db.SQL, "analytics", "",
				capability.ClickHouse24().With(capability.RoleManagement, true))

			schema, err := reader.ReadSchemaContext(readscope.Snapshot(t.Context()))

			c.Assert(err, qt.ErrorIs, readscope.ErrSnapshotIncomplete)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(schema, qt.IsNil)
		})
	}
}

// The same refusals without the snapshot mark leave the read whole and say
// what it could not inspect, which a comparison treats as undecided.
func TestReadWithoutSnapshotReportsWhatTheAccountMayNotRead_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		handler     dbtest.QueryHandler
		wantIndexes int
		wantRoles   bool
	}{
		{name: "skipping indexes", handler: skippingIndexCatalogFails(&clickhousedriver.Exception{Code: 497, Message: "Not enough privileges"}), wantRoles: true},
		{name: "roles and grants", handler: accessCatalogRefused, wantRoles: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenOneConnection(t, test.handler)
			reader := clickhouse.NewClickHouseReaderWithCapabilities(db.SQL, "analytics", "",
				capability.ClickHouse24().With(capability.RoleManagement, true))

			schema, err := reader.ReadSchemaContext(readscope.Authored(t.Context()))

			c.Assert(err, qt.IsNil)
			c.Assert(schema.Indexes, qt.HasLen, test.wantIndexes)
			c.Assert(schema.NotDescribed.Describes(coverage.Role), qt.Equals, test.wantRoles)
		})
	}
}

// A read that established every part passes as a snapshot: the table
// settings claim about tables the read did not return is not a part.
func TestSnapshotReadKeepsACompleteRead_HappyPath(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, settingsReaderQuery("MergeTree ORDER BY id"))

	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(readscope.Snapshot(t.Context()))

	c.Assert(err, qt.IsNil)
	c.Assert(schema.Tables, qt.HasLen, 1)
}
