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
)

// TestApplyStatements_ActsAsARoleOnOneSessionLive applies statements between a
// SET ROLE and a RESET ROLE through a pool that keeps no idle connection, so
// each statement that asks the pool for one gets a new session. Without a
// transaction the statements still have to share a session: the table has to
// belong to the role, and the one after the RESET to the connected role.
func TestApplyStatements_ActsAsARoleOnOneSessionLive(t *testing.T) {
	for _, mode := range []migrator.MigrationTxMode{migrator.MigrationTxModeNone, migrator.MigrationTxModeFile, migrator.MigrationTxModeAll} {
		t.Run(string(mode), func(t *testing.T) {
			c := qt.New(t)
			pool, err := sql.Open("pgx", dbtarget.DriverDSN(c, dbtarget.PostgreSQL))
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(pool.Close(), qt.IsNil) })
			pool.SetMaxIdleConns(0)
			name := fmt.Sprintf("ptah_apply_role_%d", time.Now().UnixNano())
			run := func(ctx context.Context, statement string) {
				c.Helper()
				_, err := pool.ExecContext(ctx, statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}
			run(c.Context(), "CREATE ROLE "+name)
			c.Cleanup(func() { run(context.Background(), "DROP ROLE "+name) })
			run(c.Context(), "CREATE SCHEMA "+name+" AUTHORIZATION "+name)
			c.Cleanup(func() { run(context.Background(), "DROP SCHEMA "+name+" CASCADE") })
			conn, err := dbschema.ConnectWithPool(c.Context(), pool, "postgres")
			c.Assert(err, qt.IsNil)
			var connected string
			c.Assert(pool.QueryRowContext(c.Context(), "SELECT current_user").Scan(&connected), qt.IsNil)

			err = atlasschema.ApplyStatements(c.Context(), conn, mode, []string{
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
