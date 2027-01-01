package dbschema_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/dbschema"
)

// openSQLite opens a pool through the driver Ptah reads SQLite with, capped at
// limit connections; zero leaves it unlimited.
func openSQLite(c *qt.C, dataSource string, limit int) *sql.DB {
	c.Helper()
	pool, err := sql.Open("sqlite", dataSource)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(pool.Close(), qt.IsNil) })
	pool.SetMaxOpenConns(limit)
	return pool
}

func TestConnectWithPool_HappyPath(t *testing.T) {
	tests := []struct {
		name          string
		dataSource    func(dir string) string
		dialect       string
		limit         int
		singleSession bool
	}{
		{
			name:          "an in-memory database lives in its one connection",
			dataSource:    func(string) string { return ":memory:" },
			dialect:       "sqlite",
			limit:         1,
			singleSession: true,
		},
		{
			name:       "a file database is shared by every connection",
			dataSource: func(dir string) string { return "file:" + filepath.Join(dir, "app.db") },
			dialect:    "sqlite3",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			pool := openSQLite(c, tt.dataSource(t.TempDir()), tt.limit)

			conn, err := dbschema.ConnectWithPool(context.Background(), pool, tt.dialect)

			c.Assert(err, qt.IsNil)
			info := conn.Info()
			c.Assert(info.Dialect, qt.Equals, "sqlite")
			c.Assert(info.Schema, qt.Equals, "main")
			c.Assert(info.URL, qt.Equals, "")
			c.Assert(conn.SingleSession(), qt.Equals, tt.singleSession)
			c.Assert(conn.PoolLimit(), qt.Equals, tt.limit)
			c.Assert(conn.Close(), qt.IsNil)
			c.Assert(pool.PingContext(context.Background()), qt.IsNil)
		})
	}
}

// A setting a session Ptah pinned changes does not reach the caller's next
// query: the session is discarded, and the pool opens another. A file
// database, unlike an in-memory one, survives that.
func TestConnectWithPool_HappyPath_PinnedSessionIsDiscarded(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	pool := openSQLite(c, "file:"+filepath.Join(t.TempDir(), "app.db"), 1)
	conn, err := dbschema.ConnectWithPool(ctx, pool, "sqlite")
	c.Assert(err, qt.IsNil)

	err = conn.WithSession(ctx, func(session *dbschema.DatabaseConnection) error {
		_, err := session.ExecContext(ctx, "PRAGMA foreign_keys = ON")
		return err
	})

	c.Assert(err, qt.IsNil)
	var enabled int
	c.Assert(pool.QueryRowContext(ctx, "PRAGMA foreign_keys").Scan(&enabled), qt.IsNil)
	c.Assert(enabled, qt.Equals, 0)
}

func TestConnectWithPool_FailurePath(t *testing.T) {
	t.Run("no pool", func(t *testing.T) {
		c := qt.New(t)

		conn, err := dbschema.ConnectWithPool(context.Background(), nil, "sqlite")

		c.Assert(err, qt.ErrorMatches, `no pool to connect with: db is nil`)
		c.Assert(conn, qt.IsNil)
	})
	t.Run("a dialect Ptah does not know", func(t *testing.T) {
		c := qt.New(t)
		pool := openSQLite(c, ":memory:", 1)

		conn, err := dbschema.ConnectWithPool(context.Background(), pool, "nosuchdb")

		c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedDialect)
		c.Assert(err, qt.ErrorMatches, `unsupported database dialect: nosuchdb`)
		c.Assert(conn, qt.IsNil)
	})
	t.Run("no dialect", func(t *testing.T) {
		c := qt.New(t)
		pool := openSQLite(c, ":memory:", 1)

		conn, err := dbschema.ConnectWithPool(context.Background(), pool, "")

		c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedDialect)
		c.Assert(err, qt.ErrorMatches, `unsupported database dialect: ""`)
		c.Assert(conn, qt.IsNil)
	})
	t.Run("a pool of another engine's driver", func(t *testing.T) {
		c := qt.New(t)
		pool := openSQLite(c, ":memory:", 1)

		conn, err := dbschema.ConnectWithPool(context.Background(), pool, "postgresql")

		c.Assert(err, qt.ErrorMatches, `the pool's database/sql driver is \*modernc\.org/sqlite\.Driver, and Ptah reads postgres `+
			`through the driver registered as "pgx": open the pool with that driver`)
		c.Assert(conn, qt.IsNil)
	})
	t.Run("a pool of a driver the engine does not read", func(t *testing.T) {
		c := qt.New(t)
		pool, err := sql.Open("pgx", "postgres://127.0.0.1:1/none")
		c.Assert(err, qt.IsNil)
		c.Cleanup(func() { c.Check(pool.Close(), qt.IsNil) })

		conn, err := dbschema.ConnectWithPool(context.Background(), pool, "sqlite")

		c.Assert(err, qt.ErrorMatches, `the pool's database/sql driver is \*github\.com/jackc/pgx/v5/stdlib\.Driver, and Ptah reads sqlite `+
			`through the driver registered as "sqlite" or "libsql": open the pool with that driver`)
		c.Assert(conn, qt.IsNil)
	})
	t.Run("a SQL Server pool opened under the name that rewrites statement text", func(t *testing.T) {
		c := qt.New(t)
		pool, err := sql.Open("mssql", "sqlserver://127.0.0.1:1")
		c.Assert(err, qt.IsNil)
		c.Cleanup(func() { c.Check(pool.Close(), qt.IsNil) })

		conn, err := dbschema.ConnectWithPool(context.Background(), pool, "sqlserver")

		c.Assert(err, qt.ErrorMatches, `the pool was opened under the driver name "mssql", which rewrites \? and \$n `+
			`in statement text into parameters: open it under "sqlserver"`)
		c.Assert(conn, qt.IsNil)
	})
	// The control for the row above: a pool opened under "sqlserver" passes the
	// driver check and reaches the ping, which nothing answers.
	t.Run("a SQL Server pool no server answers", func(t *testing.T) {
		c := qt.New(t)
		pool, err := sql.Open("sqlserver", "sqlserver://127.0.0.1:1?dial+timeout=2")
		c.Assert(err, qt.IsNil)
		c.Cleanup(func() { c.Check(pool.Close(), qt.IsNil) })

		conn, err := dbschema.ConnectWithPool(context.Background(), pool, "sqlserver")

		c.Assert(err, qt.ErrorMatches, `(?s)failed to ping database: .*`)
		c.Assert(conn, qt.IsNil)
	})
}
