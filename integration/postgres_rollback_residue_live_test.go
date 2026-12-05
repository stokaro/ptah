//go:build integration

package integration_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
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

			err := captureAndRestoreResidue(c, asRole(c, database, role, residueRolePassword), func(*dbschema.DatabaseConnection) {})

			c.Assert(err, qt.IsNil)
		})
	}
}

// captureAndRestoreResidue pins one session of databaseURL, captures its
// rollback residue, calls between on the same session, and returns what
// putting the residue back returned.
func captureAndRestoreResidue(c *qt.C, databaseURL string, between func(session *dbschema.DatabaseConnection)) error {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), databaseURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	var restored error
	c.Assert(conn.WithSession(c.Context(), func(session *dbschema.DatabaseConnection) error {
		restore, err := postgres.Postgres().RollbackResidue.Capture(c.Context(), session)
		c.Assert(err, qt.IsNil)
		between(session)
		restored = restore(context.WithoutCancel(c.Context()))
		return nil
	}), qt.IsNil)
	return restored
}

// execEach runs each statement on databaseURL, as the account it names.
func execEach(c *qt.C, databaseURL string, statements ...string) {
	c.Helper()
	for _, statement := range statements {
		compatDriftExec(c, databaseURL, statement)
	}
}
