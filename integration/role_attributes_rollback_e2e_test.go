//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestRoleAttributesRoundTripE2E changes every attribute of an existing role by
// a generated migration and rolls it back. The server says after each step what
// the role holds. A role the database uses nowhere is outside the description
// of the schema, and its rollback has to put the attributes back all the same:
// a superuser left behind is the worst a missing statement can do here. A role
// with no expiry and one that expires at infinity behave alike, and no ALTER
// ROLE gives the first back, so the query reads both as infinity.
func TestRoleAttributesRoundTripE2E(t *testing.T) {
	const (
		attributes = `SELECT concat_ws(' ', rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolinherit, rolreplication, rolbypassrls,
			rolconnlimit, coalesce(rolvaliduntil, 'infinity')::date) FROM pg_catalog.pg_roles WHERE rolname = '{role}'`
		before = "f f f f t f f -1 infinity"
		after  = "t t t t f t t 5 2030-01-01"
	)
	for _, test := range []struct{ name, grant string }{
		{name: "a role the database grants to", grant: "GRANT SELECT ON docs TO {role};"},
		{name: "a role the database does not use", grant: ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			role := fmt.Sprintf("ptah_attributes_%d", time.Now().UnixNano())
			named := func(text string) string { return strings.ReplaceAll(text, "{role}", role) }
			admin, err := sql.Open("pgx", dbtarget.DriverDSN(c, dbtarget.PostgreSQL))
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(admin.Close(), qt.IsNil) })
			_, err = admin.ExecContext(c.Context(), named("CREATE ROLE {role} NOLOGIN"))
			c.Assert(err, qt.IsNil)
			// Registered before the scratch database, so it runs after the
			// database that holds the role's grant is gone.
			c.Cleanup(func() {
				_, err := admin.ExecContext(context.Background(), named("DROP ROLE {role}"))
				c.Check(err, qt.IsNil)
			})
			target := dbtarget.Scratch(c, dbtarget.PostgreSQL)
			table := "CREATE TABLE docs (id integer PRIMARY KEY);\n" + named(test.grant)
			execOnDatabase(c, c.Context(), target, table)
			schema := writeSchemaSQL(c, table+named("\nCREATE ROLE {role} LOGIN SUPERUSER CREATEDB CREATEROLE NOINHERIT "+
				"REPLICATION BYPASSRLS CONNECTION LIMIT 5 VALID UNTIL '2030-01-01';\n"))
			migrations := filepath.Join(c.TempDir(), "migrations")
			held := queryStrings(c, admin, named(attributes))

			generated := runPtahIn(c, "migrations", "generate", "--db-url", target, "--schema-file", schema, "--migrations-dir", migrations, "--name", "attributes")
			assertRunExited(c, generated, 0)
			up := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", migrations)
			assertRunExited(c, up, 0)
			changed := queryStrings(c, admin, named(attributes))
			down := runPtahIn(c, "migrations", "down", "--db-url", target, "--migrations-dir", migrations, "--target", "0", "--confirm")
			assertRunExited(c, down, 0)

			c.Assert(held, qt.DeepEquals, []string{before})
			c.Assert(changed, qt.DeepEquals, []string{after})
			c.Assert(queryStrings(c, admin, named(attributes)), qt.DeepEquals, []string{before})
		})
	}
}
