//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/coverage"
	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/readscope"
)

// TestMySQLFamilySnapshotReadRefusesTheRolesTheAccountMayNotReadLive reads a
// database as an account granted ALL on it and nothing else. The privilege
// views hide the other grantees from such an account, so the read records the
// roles as not inspected. Read as a snapshot, which a checkpoint writes out as
// the schema the history left, it refuses, names the server it reached and
// the grant that shows the roles, rather than describing the database as if
// the server held no role.
// The checkpoint itself never gets that far on these servers: the shadow
// cleanup demands global SELECT, which reads the mysql database, and refuses
// a partial revoke of it.
func TestMySQLFamilySnapshotReadRefusesTheRolesTheAccountMayNotReadLive(t *testing.T) {
	tests := []struct {
		name   string
		admin  dbtarget.Engine
		engine string
	}{
		{name: "MySQL", admin: dbtarget.MySQLAdmin, engine: "mysql"},
		{name: "MariaDB", admin: dbtarget.MariaDBAdmin, engine: "mariadb"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, test.admin)
			name, adminURL := scratch.database(c, "snap_roles")
			// A MySQL account name holds at most 32 characters.
			user := fmt.Sprintf("ptah_snr_%d", time.Now().UnixNano()%1_000_000_000)
			createMySQLUser(c, c.Context(), scratch.admin, user, "snapshot")
			c.Cleanup(func() { dropMySQLUser(c, context.Background(), scratch.admin, user) })
			_, err := scratch.admin.ExecContext(c.Context(), fmt.Sprintf("GRANT ALL ON `%s`.* TO '%s'@'%%'", name, user))
			c.Assert(err, qt.IsNil)
			conn := connectDevDialect(c, replaceMySQLCredentials(c, adminURL, user, "snapshot"))

			_, snapshotErr := dbschema.ReadSchemaWithSchemasContext(readscope.Snapshot(readscope.Authored(c.Context())), conn, nil)
			read, err := dbschema.ReadSchemaWithSchemasContext(readscope.Authored(c.Context()), conn, nil)

			c.Assert(snapshotErr, qt.ErrorIs, readscope.ErrSnapshotIncomplete)
			c.Assert(snapshotErr, qt.ErrorMatches, test.engine+`: a snapshot of the database would leave out what the read could not establish: `+
				`the roles, their grants and their memberships \(the account may not read the mysql database; `+
				`grant SELECT on mysql\.\* to the connection's user\)`)
			c.Assert(err, qt.IsNil)
			c.Assert(read.NotDescribed.Objects, qt.Contains, coverage.Refused(coverage.Role))
		})
	}
}

// TestOracleSnapshotReadRefusesTheRolesTheAccountMayNotReadLive reads the
// schema of an ordinary schema owner, which DBA_ROLES refuses with ORA-00942,
// so the read records the roles as not inspected. Read as a snapshot it
// refuses and names the grant that shows them. An Oracle checkpoint never gets
// that far: the replay guard refuses every Oracle statement.
func TestOracleSnapshotReadRefusesTheRolesTheAccountMayNotReadLive(t *testing.T) {
	c := qt.New(t)
	conn := connectDevDialect(c, dbtarget.URL(c, dbtarget.Oracle))

	_, snapshotErr := dbschema.ReadSchemaWithSchemasContext(readscope.Snapshot(readscope.Authored(c.Context())), conn, nil)
	read, err := dbschema.ReadSchemaWithSchemasContext(readscope.Authored(c.Context()), conn, nil)

	c.Assert(snapshotErr, qt.ErrorIs, readscope.ErrSnapshotIncomplete)
	c.Assert(snapshotErr, qt.ErrorMatches, `oracle: a snapshot of the database would leave out what the read could not establish: `+
		`the roles and their grants \(the account may not read DBA_ROLES; grant SELECT on SYS\.DBA_ROLES to the connection's user\)`)
	c.Assert(err, qt.IsNil)
	c.Assert(read.NotDescribed.Objects, qt.Contains, coverage.Refused(coverage.Role))
}
