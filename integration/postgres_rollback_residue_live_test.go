//go:build integration

package integration_test

import (
	"context"
	"net/url"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/migrateclean"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/postgres"
)

// rollbackResidueEngines are the PostgreSQL servers the rollback residue is
// read on.
var rollbackResidueEngines = []dbtarget.Engine{dbtarget.PostgreSQL, dbtarget.PostgreSQL13}

// residueRolePassword is the password of the login role a test creates to
// read the residue without the privileges of a superuser, who passes every
// privilege check.
const residueRolePassword = "residue"

// TestPostgresRollbackResidueLive_HappyPath captures the session of a replay
// and puts it back, on a server.
func TestPostgresRollbackResidueLive_HappyPath(t *testing.T) {
	for _, engine := range rollbackResidueEngines {
		t.Run(engine.String()+"/a sequence in a schema the session has no USAGE on", func(t *testing.T) {
			c := qt.New(t)
			role := roleWithoutTemporary(c, dbtarget.URL(c, engine), "CREATE ROLE %s LOGIN PASSWORD '"+residueRolePassword+"'")
			database := newHistoryReplayDatabase(c, engine, "residue")
			execEach(c, database,
				"CREATE SCHEMA locked",
				"CREATE SEQUENCE locked.s",
				"GRANT SELECT, UPDATE ON SEQUENCE locked.s TO "+role,
			)

			err := captureAndRestoreResidue(c, asRole(c, database, role, residueRolePassword), migratorext.ResidueScope{},
				func(*dbschema.DatabaseConnection) {})

			c.Assert(err, qt.IsNil)
		})
		t.Run(engine.String()+"/a sequence outside the scope, which another session advances", func(t *testing.T) {
			c := qt.New(t)
			database := newHistoryReplayDatabase(c, engine, "residue")
			execEach(c, database, "CREATE SCHEMA dev", "CREATE SCHEMA other", "CREATE SEQUENCE other.s")

			err := captureAndRestoreResidue(c, database, migratorext.ResidueScope{Schemas: []string{"dev"}},
				func(*dbschema.DatabaseConnection) { execEach(c, database, "SELECT nextval('other.s')") })

			c.Assert(err, qt.IsNil)
			c.Assert(residueValue(c, database, "SELECT nextval('other.s')"), qt.Equals, int64(2))
		})
		t.Run(engine.String()+"/a sequence restarted and not called since, which the session advances", func(t *testing.T) {
			c := qt.New(t)
			database := newHistoryReplayDatabase(c, engine, "residue")
			execEach(c, database, "CREATE SEQUENCE s", "ALTER SEQUENCE s RESTART WITH 100")

			err := captureAndRestoreResidue(c, database, migratorext.ResidueScope{},
				func(session *dbschema.DatabaseConnection) { advanceOnSession(c, session, "s", 2) })

			c.Assert(err, qt.IsNil)
			c.Assert(residueValue(c, database, "SELECT nextval('s')"), qt.Equals, int64(100))
		})
		t.Run(engine.String()+"/a sequence called before, which the session advances", func(t *testing.T) {
			c := qt.New(t)
			database := newHistoryReplayDatabase(c, engine, "residue")
			execEach(c, database, "CREATE SEQUENCE s", "SELECT nextval('s')")

			err := captureAndRestoreResidue(c, database, migratorext.ResidueScope{},
				func(session *dbschema.DatabaseConnection) { advanceOnSession(c, session, "s", 2) })

			c.Assert(err, qt.IsNil)
			c.Assert(residueValue(c, database, "SELECT nextval('s')"), qt.Equals, int64(2))
		})
		t.Run(engine.String()+"/a cached sequence the session took a value of, which it takes more of", func(t *testing.T) {
			c := qt.New(t)
			database := newHistoryReplayDatabase(c, engine, "residue")
			execEach(c, database, "CREATE SEQUENCE s CACHE 20")

			err := captureAndRestoreResidueAfter(c, database, migratorext.ResidueScope{},
				func(session *dbschema.DatabaseConnection) { advanceOnSession(c, session, "s", 1) },
				func(session *dbschema.DatabaseConnection) { advanceOnSession(c, session, "s", 2) })

			c.Assert(err, qt.IsNil)
			c.Assert(residueValue(c, database, "SELECT nextval('s')"), qt.Equals, int64(2))
		})
		t.Run(engine.String()+"/a cached sequence another session called, which the session advances", func(t *testing.T) {
			c := qt.New(t)
			database := newHistoryReplayDatabase(c, engine, "residue")
			execEach(c, database, "CREATE SEQUENCE s CACHE 20", "SELECT nextval('s')")

			err := captureAndRestoreResidue(c, database, migratorext.ResidueScope{},
				func(session *dbschema.DatabaseConnection) { advanceOnSession(c, session, "s", 2) })

			c.Assert(err, qt.IsNil)
			c.Assert(residueValue(c, database, "SELECT nextval('s')"), qt.Equals, int64(21))
		})
		t.Run(engine.String()+"/a sequence an extension owns, which another session advances", func(t *testing.T) {
			c := qt.New(t)
			database := newHistoryReplayDatabase(c, engine, "residue")
			execEach(c, database, "CREATE SEQUENCE runid_seq", "ALTER EXTENSION plpgsql ADD SEQUENCE runid_seq")

			err := captureAndRestoreResidue(c, database, migratorext.ResidueScope{},
				func(*dbschema.DatabaseConnection) { execEach(c, database, "SELECT nextval('runid_seq')") })

			c.Assert(err, qt.IsNil)
			c.Assert(residueValue(c, database, "SELECT nextval('runid_seq')"), qt.Equals, int64(2))
		})
	}
}

// TestClaimedSchemasLive_HappyPath names the schemas a replay owns of a dev
// database: every schema where the URL selects none, and the one it selects
// otherwise. A replay puts back only what it owns.
func TestClaimedSchemasLive_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		params map[string]string
		want   []string
	}{
		{name: "a URL that selects no schema"},
		{name: "a URL that selects one", params: map[string]string{"search_path": "dev"}, want: []string{"dev"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := newHistoryReplayDatabase(c, dbtarget.PostgreSQL, "claimed")
			execEach(c, database, "CREATE SCHEMA dev")
			conn := connectDevDialect(c, withURLParams(c, database, test.params))

			c.Assert(migrateclean.ClaimedSchemas(conn), qt.DeepEquals, test.want)
		})
	}
}

// captureAndRestoreResidue pins one session of databaseURL, captures its
// rollback residue in scope, with the server version the session reports,
// calls between on the same session, and returns what putting the residue back
// returned.
func captureAndRestoreResidue(
	c *qt.C,
	databaseURL string,
	scope migratorext.ResidueScope,
	between func(session *dbschema.DatabaseConnection),
) error {
	c.Helper()
	return captureAndRestoreResidueAfter(c, databaseURL, scope, func(*dbschema.DatabaseConnection) {}, between)
}

// captureAndRestoreResidueAfter is [captureAndRestoreResidue] on a session
// that prepare ran on first.
func captureAndRestoreResidueAfter(
	c *qt.C,
	databaseURL string,
	scope migratorext.ResidueScope,
	prepare, between func(session *dbschema.DatabaseConnection),
) error {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), databaseURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	var restored error
	c.Assert(conn.WithSession(c.Context(), func(session *dbschema.DatabaseConnection) error {
		prepare(session)
		scope.ServerVersion = session.Info().Version
		restore, err := postgres.Postgres().RollbackResidue.Capture(c.Context(), session, scope)
		c.Assert(err, qt.IsNil)
		between(session)
		restored = restore(context.WithoutCancel(c.Context()))
		return nil
	}), qt.IsNil)
	return restored
}

// advanceOnSession takes times values of sequence on session.
func advanceOnSession(c *qt.C, session *dbschema.DatabaseConnection, sequence string, times int) {
	c.Helper()
	for range times {
		_, err := session.ExecContext(c.Context(), "SELECT nextval($1::regclass)", sequence)
		c.Assert(err, qt.IsNil)
	}
}

// execEach runs each statement on databaseURL, as the account it names.
func execEach(c *qt.C, databaseURL string, statements ...string) {
	c.Helper()
	for _, statement := range statements {
		compatDriftExec(c, databaseURL, statement)
	}
}

// residueValue runs query, which answers one integer, on databaseURL in a
// session of its own.
func residueValue(c *qt.C, databaseURL, query string) int64 {
	c.Helper()
	conn := connectDevDialect(c, databaseURL)
	var value int64
	c.Assert(conn.QueryRowContext(c.Context(), query).Scan(&value), qt.IsNil)
	return value
}

// withURLParams is databaseURL with each of params set in its query.
func withURLParams(c *qt.C, databaseURL string, params map[string]string) string {
	c.Helper()
	parsed, err := url.Parse(databaseURL)
	c.Assert(err, qt.IsNil)
	query := parsed.Query()
	for name, value := range params {
		query.Set(name, value)
	}
	parsed.RawQuery = query.Encode()
	return parsed.String()
}
