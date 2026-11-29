//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/internal/dbtarget"
)

// sequenceGrantByNameEngines are the PostgreSQL-family engines that take a
// grant on a table name as a grant on the sequence of that name.
var sequenceGrantByNameEngines = []struct {
	name   string
	engine dbtarget.Engine
}{
	{name: "postgresql", engine: dbtarget.PostgreSQL},
	{name: "cockroachdb", engine: dbtarget.CockroachDB},
	{name: "yugabytedb", engine: dbtarget.YugabyteDB},
}

// TestSchemaApplySettlesAGrantOnASequenceNameE2E applies a schema file that
// grants on two sequences by name, one with no object kind and one with TABLE,
// reads the privileges back from the server, and plans once more: the plan is
// empty. Read as grants on tables, the file's grants never match the sequence
// grants the read reports, and every run revokes the privileges and grants
// them again (stokaro/ptah#6656).
func TestSchemaApplySettlesAGrantOnASequenceNameE2E(t *testing.T) {
	for _, test := range sequenceGrantByNameEngines {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target, role := newSequenceGrantFixture(c, test.engine)
			file := writeDeclaredSchemaFile(c, "schema.sql", strings.ReplaceAll(`CREATE SEQUENCE s1;
CREATE SEQUENCE s2;
CREATE ROLE {role};
GRANT SELECT ON s1 TO {role};
GRANT UPDATE ON TABLE s2 TO {role};
`, "{role}", quoteE2EIdent(role)))

			applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(sequencePrivilegesHeld(c, target, role), qt.Equals, "s1 SELECT=true UPDATE=false; s2 SELECT=false UPDATE=true")
			settled := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run")
			c.Assert(settled.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", settled.Stdout, settled.Stderr))
			c.Assert(settled.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
		})
	}
}

// newSequenceGrantFixture creates an empty database on engine and names a
// role for the schema file to create. A role belongs to the server rather
// than the database, so it is dropped on its own, after the database.
func newSequenceGrantFixture(c *qt.C, engine dbtarget.Engine) (target, role string) {
	c.Helper()
	adminURL := dbtarget.URL(c, engine)
	admin, err := sql.Open("pgx", postgresFamilyDriverURL(c, adminURL))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(admin.Close(), qt.IsNil) })
	stamp := time.Now().UnixNano()
	role = fmt.Sprintf("ptah_seq_grant_%d", stamp)
	c.Cleanup(func() {
		_, dropErr := admin.ExecContext(context.Background(), "DROP ROLE IF EXISTS "+quoteE2EIdent(role))
		c.Check(dropErr, qt.IsNil, qt.Commentf("drop role %s", role))
	})
	database := fmt.Sprintf("ptah_seq_grant_db_%d", stamp)
	createE2EDatabase(c, c.Context(), admin, database)
	c.Cleanup(func() { dropPostgresFamilyE2EDatabase(c, admin, database) })
	return replaceDatabaseName(c, adminURL, database), role
}

// sequencePrivilegesHeld reports whether role holds SELECT and UPDATE on the
// sequences s1 and s2, as the server answers has_sequence_privilege.
func sequencePrivilegesHeld(c *qt.C, database, role string) string {
	c.Helper()
	db, err := sql.Open("pgx", postgresFamilyDriverURL(c, database))
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(db.Close(), qt.IsNil) }()
	var held string
	c.Assert(db.QueryRowContext(c.Context(), `SELECT
		's1 SELECT=' || has_sequence_privilege($1, 's1', 'SELECT')::text ||
		' UPDATE=' || has_sequence_privilege($1, 's1', 'UPDATE')::text ||
		'; s2 SELECT=' || has_sequence_privilege($1, 's2', 'SELECT')::text ||
		' UPDATE=' || has_sequence_privilege($1, 's2', 'UPDATE')::text`, role).Scan(&held), qt.IsNil)
	return held
}
