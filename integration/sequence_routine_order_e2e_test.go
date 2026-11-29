//go:build integration

package integration_test

import (
	"database/sql"
	"testing"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/internal/dbtarget"
)

// sequenceRoutineOrderEngines are the PostgreSQL-family engines, each of which
// resolves a LANGUAGE sql body when it creates the routine.
var sequenceRoutineOrderEngines = []struct {
	name   string
	engine dbtarget.Engine
}{
	{name: "postgresql", engine: dbtarget.PostgreSQL},
	{name: "cockroachdb", engine: dbtarget.CockroachDB},
	{name: "yugabytedb", engine: dbtarget.YugabyteDB},
}

// TestSchemaApplyCreatesASequenceBeforeARoutineThatTakesItsValueE2E applies a
// schema file whose LANGUAGE sql function takes the next value of a sequence
// the same plan creates, and calls the function. The server resolves such a
// body when it creates the routine, so a plan that creates the routine first
// is refused with `relation "s" does not exist` on all three engines.
func TestSchemaApplyCreatesASequenceBeforeARoutineThatTakesItsValueE2E(t *testing.T) {
	for _, test := range sequenceRoutineOrderEngines {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := declaredSchemaTarget(c, test.engine)
			file := writeDeclaredSchemaFile(c, "schema.sql", `CREATE SEQUENCE s;
CREATE FUNCTION nx() RETURNS int8 LANGUAGE sql AS $$ SELECT nextval('s') $$;
`)

			applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(nextSequenceValue(c, target), qt.Equals, int64(1))
		})
	}
}

// nextSequenceValue calls the function nx in database.
func nextSequenceValue(c *qt.C, database string) int64 {
	c.Helper()
	db, err := sql.Open("pgx", postgresFamilyDriverURL(c, database))
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(db.Close(), qt.IsNil) }()
	var value int64
	c.Assert(db.QueryRowContext(c.Context(), "SELECT nx()").Scan(&value), qt.IsNil)
	return value
}
