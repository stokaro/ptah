//go:build integration

package atlasschema_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the PostgreSQL driver

	"ptah.run/dbschema"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/migrator"
	"ptah.run/migration/shadow"
)

// TestActsAsARoleOnOneSessionLive runs statements between a SET ROLE and a
// RESET ROLE through a pool that keeps no idle connection, so each statement
// that asks the pool for one gets a new session. Without a transaction the
// statements still have to share a session: the table has to belong to the
// role, and the one after the RESET to the connected role. An apply runs them,
// and so does a rollback derived from the schemas.
func TestActsAsARoleOnOneSessionLive(t *testing.T) {
	apply := func(mode migrator.MigrationTxMode) func(context.Context, *dbschema.DatabaseConnection, []string) error {
		return func(ctx context.Context, conn *dbschema.DatabaseConnection, statements []string) error {
			return atlasschema.ApplyStatements(ctx, conn, mode, statements)
		}
	}
	for _, test := range []struct {
		name string
		run  func(context.Context, *dbschema.DatabaseConnection, []string) error
	}{
		{name: "an apply without a transaction", run: apply(migrator.MigrationTxModeNone)},
		{name: "an apply in one transaction", run: apply(migrator.MigrationTxModeAll)},
		{name: "a derived rollback", run: func(ctx context.Context, conn *dbschema.DatabaseConnection, statements []string) error {
			return shadow.DynamicRollbackPlan{Statements: statements}.Apply(ctx, conn)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			pool, err := sql.Open("pgx", dbtarget.DriverDSN(c, dbtarget.PostgreSQL))
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(pool.Close(), qt.IsNil) })
			pool.SetMaxIdleConns(0)
			name := fmt.Sprintf("ptah_apply_role_%d", time.Now().UnixNano())
			execute := func(ctx context.Context, statement string) {
				c.Helper()
				_, err := pool.ExecContext(ctx, statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}
			execute(c.Context(), "CREATE ROLE "+name)
			c.Cleanup(func() { execute(context.Background(), "DROP ROLE "+name) })
			execute(c.Context(), "CREATE SCHEMA "+name+" AUTHORIZATION "+name)
			c.Cleanup(func() { execute(context.Background(), "DROP SCHEMA "+name+" CASCADE") })
			conn, err := dbschema.ConnectWithPool(c.Context(), pool, "postgres")
			c.Assert(err, qt.IsNil)
			var connected string
			c.Assert(pool.QueryRowContext(c.Context(), "SELECT current_user").Scan(&connected), qt.IsNil)

			err = test.run(c.Context(), conn, []string{
				`SET ROLE "` + name + `"`, "CREATE TABLE " + name + ".theirs (id integer)", "RESET ROLE", "CREATE TABLE " + name + ".ours (id integer)",
			})

			c.Assert(err, qt.IsNil)
			owners := make(map[string]string)
			rows, err := pool.QueryContext(c.Context(), "SELECT tablename, tableowner FROM pg_tables WHERE schemaname = $1", name)
			c.Assert(err, qt.IsNil)
			defer rows.Close()
			for rows.Next() {
				var table, owner string
				c.Assert(rows.Scan(&table, &owner), qt.IsNil)
				owners[table] = owner
			}
			c.Assert(rows.Err(), qt.IsNil)
			c.Assert(owners, qt.DeepEquals, map[string]string{"theirs": name, "ours": connected})
		})
	}
}
