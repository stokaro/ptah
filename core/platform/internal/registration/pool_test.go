package registration_test

import (
	"context"
	"database/sql"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
)

// TestConnectWithPool_FailurePath_AnEngineReachedOtherwise registers an engine
// Ptah does not ship, the way a provider's dialect is registered. Ptah opens a
// provider's connection itself, so a database/sql pool cannot serve it, and
// one is refused before anything runs on it.
func TestConnectWithPool_FailurePath_AnEngineReachedOtherwise(t *testing.T) {
	c := qt.New(t)
	c.Assert(platform.Register(described("pooldb", "")), qt.IsNil)
	pool, err := sql.Open("sqlite", ":memory:")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(pool.Close(), qt.IsNil) })

	conn, err := dbschema.ConnectWithPool(context.Background(), pool, "pooldb")

	c.Assert(err, qt.ErrorMatches, `pooldb is not reached through a database/sql pool: Ptah opens its own `+
		`connection to it, so connect with a database URL instead`)
	c.Assert(conn, qt.IsNil)
}
