//go:build integration

package migrator_test

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	qt "github.com/frankban/quicktest"
	mysqldriver "github.com/go-sql-driver/mysql"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/migrator"
)

// A program that already holds a pool, such as the one behind its ORM, runs
// its migrations through it with dbschema.ConnectWithPool. The pool stays the
// program's: closing the connection leaves it open, and a setting a migration
// changes on the session the run pinned does not reach any of its connections,
// because the run discards that session.

// callerPoolEngine is an engine whose driver a program opens its pool with.
type callerPoolEngine struct {
	name    string
	engine  dbtarget.Engine
	driver  string
	dialect string
	// setting changes a setting of the session it runs on.
	setting string
	// read reads that setting back.
	read string
	// create and drop make and remove a namespace, a schema or a database;
	// move sends the session's name resolution to it, and where reads where
	// it resolves. Each takes the namespace's name.
	create string
	drop   string
	move   string
	where  string
	// sleep holds the session for a second.
	sleep string
}

var callerPoolEngines = []callerPoolEngine{
	{
		name:    "postgres",
		engine:  dbtarget.PostgreSQL,
		driver:  "pgx",
		dialect: "postgres",
		setting: "SET search_path TO ptah_pool_probe;",
		read:    "SHOW search_path",
		create:  "CREATE SCHEMA %s",
		drop:    "DROP SCHEMA IF EXISTS %s CASCADE",
		move:    "SET search_path TO %s;",
		where:   "SHOW search_path",
		sleep:   "SELECT pg_sleep(1);",
	},
	{
		name:    "mysql",
		engine:  dbtarget.MySQL,
		driver:  "mysql",
		dialect: "mysql",
		setting: "SET @ptah_pool_probe = 'set by a migration';",
		read:    "SELECT COALESCE(@ptah_pool_probe, '')",
		create:  "CREATE DATABASE %s",
		drop:    "DROP DATABASE IF EXISTS %s",
		move:    "USE %s;",
		where:   "SELECT COALESCE(DATABASE(), '')",
		sleep:   "DO SLEEP(1);",
	},
	{
		name:    "mariadb",
		engine:  dbtarget.MariaDB,
		driver:  "mysql",
		dialect: "mariadb",
		setting: "SET @ptah_pool_probe = 'set by a migration';",
		read:    "SELECT COALESCE(@ptah_pool_probe, '')",
		create:  "CREATE DATABASE %s",
		drop:    "DROP DATABASE IF EXISTS %s",
		move:    "USE %s;",
		where:   "SELECT COALESCE(DATABASE(), '')",
		sleep:   "DO SLEEP(1);",
	},
}

// callerPoolRun is a pool the test opens as a program would, and the names
// its run uses, suffixed so runs on the shared database do not collide.
type callerPoolRun struct {
	engine         callerPoolEngine
	dsn            string
	pool           *sql.DB
	table          string
	migrationTable string
	// elsewhere is the namespace the engine's move sends name resolution to.
	elsewhere string
}

// newCallerPoolRun opens a pool limited to limit connections, which keeps
// that many idle, so a session returned to it stays there to be read.
func newCallerPoolRun(c *qt.C, engine callerPoolEngine, limit int) *callerPoolRun {
	c.Helper()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	run := &callerPoolRun{
		engine:         engine,
		dsn:            dbtarget.DriverDSN(c, engine.engine),
		table:          "pool_widgets_" + suffix,
		migrationTable: "schema_migrations_pool_" + suffix,
		elsewhere:      "ptah_pool_elsewhere_" + suffix,
	}
	run.pool = run.open(c, run.dsn, limit)
	_, err := run.pool.ExecContext(context.Background(), fmt.Sprintf(engine.create, run.elsewhere))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		ctx := context.Background()
		_, _ = run.pool.ExecContext(ctx, "DROP TABLE IF EXISTS "+run.table)
		for _, statement := range dropRevisionTableStatements(run.migrationTable) {
			_, _ = run.pool.ExecContext(ctx, statement)
		}
		_, _ = run.pool.ExecContext(ctx, fmt.Sprintf(engine.drop, run.elsewhere))
	})
	return run
}

func (r *callerPoolRun) open(c *qt.C, dsn string, limit int) *sql.DB {
	c.Helper()
	pool, err := sql.Open(r.engine.driver, dsn)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(pool.Close(), qt.IsNil) })
	pool.SetMaxOpenConns(limit)
	pool.SetMaxIdleConns(limit)
	return pool
}

// migrations creates and fills the run's table, then changes a setting of
// the session the run pinned, on the way up and on the way down. The first
// migration's down file names no table, so it runs whatever the second one
// left on the session; the run's cleanup drops the table.
func (r *callerPoolRun) migrations(extra string) fstest.MapFS {
	return fstest.MapFS{
		"0000000001_widgets.up.sql": {Data: fmt.Appendf(nil,
			"CREATE TABLE %[1]s (id int PRIMARY KEY, name varchar(20) NOT NULL);\n%[2]s\nINSERT INTO %[1]s VALUES (1, 'one');\n",
			r.table, extra)},
		"0000000001_widgets.down.sql": {Data: []byte("SELECT 1;\n")},
		"0000000002_setting.up.sql":   {Data: []byte(r.engine.setting + "\n")},
		"0000000002_setting.down.sql": {Data: []byte(r.engine.setting + "\n")},
	}
}

func (r *callerPoolRun) migrator(c *qt.C, pool *sql.DB, extra string) *migrator.Migrator {
	c.Helper()
	conn, err := dbschema.ConnectWithPool(context.Background(), pool, r.engine.dialect)
	c.Assert(err, qt.IsNil)
	m, err := migrator.NewFSMigrator(conn, r.migrations(extra))
	c.Assert(err, qt.IsNil)
	return m.WithMigrationsTable("", r.migrationTable)
}

// settings reads the setting on every connection the pool keeps, holding
// them all at once so each answer comes from another one.
func (r *callerPoolRun) settings(c *qt.C, count int) []string {
	c.Helper()
	return r.readEach(c, count, r.engine.read)
}

// readEach runs query on count connections of the pool held at once.
func (r *callerPoolRun) readEach(c *qt.C, count int, query string) []string {
	c.Helper()
	ctx := context.Background()
	sessions := make([]*sql.Conn, 0, count)
	values := make([]string, 0, count)
	for range count {
		session, err := r.pool.Conn(ctx)
		c.Assert(err, qt.IsNil)
		sessions = append(sessions, session)
		var value string
		c.Assert(session.QueryRowContext(ctx, query).Scan(&value), qt.IsNil)
		values = append(values, value)
	}
	for _, session := range sessions {
		c.Assert(session.Close(), qt.IsNil)
	}
	return values
}

// rows counts the rows of the run's table, or answers -1 when there is no
// such table.
func (r *callerPoolRun) rows(c *qt.C) int {
	c.Helper()
	var count int
	if err := r.pool.QueryRowContext(context.Background(), "SELECT count(*) FROM "+r.table).Scan(&count); err != nil {
		return -1
	}
	return count
}

func TestConnectWithPool_HappyPathLive(t *testing.T) {
	for _, engine := range callerPoolEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			run := newCallerPoolRun(c, engine, 3)
			fresh := run.settings(c, 3)
			m := run.migrator(c, run.pool, "")

			err := m.MigrateUp(ctx)

			c.Assert(err, qt.IsNil)
			pending, err := m.GetPendingMigrations(ctx)
			c.Assert(err, qt.IsNil)
			c.Assert(pending, qt.HasLen, 0)
			c.Assert(m.MigrateUp(ctx), qt.IsNil)
			applied, err := m.GetAppliedMigrations(ctx)
			c.Assert(err, qt.IsNil)
			c.Assert(applied, qt.DeepEquals, []int64{1, 2})
			c.Assert(run.rows(c), qt.Equals, 1)
			c.Assert(run.settings(c, 3), qt.DeepEquals, fresh)
		})
	}
}

// A setting a migration changes stays on the session the run pinned, whatever
// the run's direction and transaction mode, and that session is discarded, so
// none of the pool's connections carries the setting afterwards. Within the
// run the setting holds for the next file, and the history the run writes
// stays where it is.
func TestConnectWithPool_HappyPathLive_SettingsStayInTheRun(t *testing.T) {
	tests := []struct {
		name string
		mode migrator.MigrationTxMode
	}{
		{name: "a transaction for each file", mode: migrator.MigrationTxModeFile},
		{name: "no transaction", mode: migrator.MigrationTxModeNone},
	}
	for _, engine := range callerPoolEngines {
		for _, tt := range tests {
			t.Run(engine.name+"/down in "+tt.name, func(t *testing.T) {
				c := qt.New(t)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				run := newCallerPoolRun(c, engine, 3)
				fresh := run.settings(c, 3)
				m := run.migrator(c, run.pool, "").WithTransactionMode(tt.mode)
				c.Assert(m.MigrateUp(ctx), qt.IsNil)

				err := m.MigrateDownTo(ctx, 0)

				c.Assert(err, qt.IsNil)
				applied, err := m.GetAppliedMigrations(ctx)
				c.Assert(err, qt.IsNil)
				c.Assert(applied, qt.HasLen, 0)
				c.Assert(run.settings(c, 3), qt.DeepEquals, fresh)
			})
		}
	}
}

// A down file without a transaction that moves name resolution elsewhere
// leaves the run's session there, and the next file, in a transaction on that
// session, still records its reversion in the run's history rather than in a
// table of that name elsewhere. The MySQL family refuses USE in a file that
// runs in a transaction, so the move sits in one that does not.
func TestConnectWithPool_HappyPathLive_TheHistoryStaysWhereItIs(t *testing.T) {
	for _, engine := range callerPoolEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			run := newCallerPoolRun(c, engine, 3)
			fresh := run.readEach(c, 3, engine.where)
			move := "-- atlas:txmode none\n" + fmt.Sprintf(engine.move, run.elsewhere) + "\n"
			conn, err := dbschema.ConnectWithPool(ctx, run.pool, engine.dialect)
			c.Assert(err, qt.IsNil)
			m, err := migrator.NewFSMigrator(conn, fstest.MapFS{
				"0000000001_widgets.up.sql":   {Data: fmt.Appendf(nil, "CREATE TABLE %s (id int PRIMARY KEY);\n", run.table)},
				"0000000001_widgets.down.sql": {Data: []byte("SELECT 1;\n")},
				"0000000002_move.up.sql":      {Data: []byte(move)},
				"0000000002_move.down.sql":    {Data: []byte(move)},
			})
			c.Assert(err, qt.IsNil)
			m = m.WithMigrationsTable("", run.migrationTable)
			c.Assert(m.MigrateUp(ctx), qt.IsNil)

			err = m.MigrateDownTo(ctx, 0)

			c.Assert(err, qt.IsNil)
			applied, err := m.GetAppliedMigrations(ctx)
			c.Assert(err, qt.IsNil)
			c.Assert(applied, qt.HasLen, 0)
			c.Assert(run.readEach(c, 3, engine.where), qt.DeepEquals, fresh)
		})
	}
}

// PostgreSQL runs a whole up run in one transaction, and a plain SET in it
// outlives the commit. The MySQL family commits each DDL statement on its own,
// so it has no such run.
func TestConnectWithPool_HappyPathLive_OneTransactionKeepsItsSettings(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	run := newCallerPoolRun(c, callerPoolEngines[0], 3)
	fresh := run.settings(c, 3)
	m := run.migrator(c, run.pool, "").WithTransactionMode(migrator.MigrationTxModeAll)

	err := m.MigrateUp(ctx)

	c.Assert(err, qt.IsNil)
	applied, err := m.GetAppliedMigrations(ctx)
	c.Assert(err, qt.IsNil)
	c.Assert(applied, qt.DeepEquals, []int64{1, 2})
	c.Assert(run.settings(c, 3), qt.DeepEquals, fresh)
}

// Closing the connection leaves the caller's pool open.
func TestConnectWithPool_HappyPathLive_CloseLeavesThePoolOpen(t *testing.T) {
	for _, engine := range callerPoolEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			run := newCallerPoolRun(c, engine, 3)
			conn, err := dbschema.ConnectWithPool(context.Background(), run.pool, engine.dialect)
			c.Assert(err, qt.IsNil)

			c.Assert(conn.Close(), qt.IsNil)

			c.Assert(run.pool.PingContext(context.Background()), qt.IsNil)
		})
	}
}

// Two programs migrating one database through pools of their own wait for
// each other on the migration lock, so the migration runs once.
func TestConnectWithPool_HappyPathLive_TheMigrationLockHolds(t *testing.T) {
	for _, engine := range callerPoolEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			run := newCallerPoolRun(c, engine, 3)
			first := run.migrator(c, run.pool, engine.sleep)
			second := run.migrator(c, run.open(c, run.dsn, 3), engine.sleep)
			errs := make([]error, 2)
			var wg sync.WaitGroup
			for i, m := range []*migrator.Migrator{first, second} {
				wg.Go(func() { errs[i] = m.MigrateUp(ctx) })
			}

			wg.Wait()

			c.Assert(errs, qt.DeepEquals, []error{nil, nil})
			c.Assert(run.rows(c), qt.Equals, 1)
			applied, err := first.GetAppliedMigrations(ctx)
			c.Assert(err, qt.IsNil)
			c.Assert(applied, qt.DeepEquals, []int64{1, 2})
		})
	}
}

// A run that would hold more of the pool's connections at once than the pool
// opens is refused before it waits for one that none of them releases: under
// the migration lock, the lock's session and the history's on the way in,
// and the session the migrations run on besides once it starts them.
func TestConnectWithPool_FailurePathLive_ThePoolIsTooSmall(t *testing.T) {
	tests := []struct {
		name    string
		limit   int
		wantErr string
	}{
		{
			name:  "one connection",
			limit: 1,
			wantErr: `cannot run migrate up: the pool's open-connection limit is 1, and this run holds 2 connections at once: ` +
				`the migration lock's session and one for the revision history; raise the limit to at least 2 with SetMaxOpenConns`,
		},
		{
			name:  "two connections",
			limit: 2,
			wantErr: `cannot run the migrations: the pool's open-connection limit is 2, and this run holds 3 connections at once: ` +
				`the migration lock's session, the session the migrations run on and one for the revision history; ` +
				`raise the limit to at least 3 with SetMaxOpenConns`,
		},
	}
	for _, engine := range callerPoolEngines {
		for _, tt := range tests {
			t.Run(engine.name+"/"+tt.name, func(t *testing.T) {
				c := qt.New(t)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				run := newCallerPoolRun(c, engine, tt.limit)
				m := run.migrator(c, run.pool, "")

				err := m.MigrateUp(ctx)

				c.Assert(err, qt.ErrorMatches, tt.wantErr)
				c.Assert(run.rows(c), qt.Equals, -1)
			})
		}
	}
}

// A down run holds as many connections as an up run: the run's session, the
// history's, and the lock's where it runs under the migration lock. A file run
// without a transaction pins its session as one in a transaction does.
func TestConnectWithPool_FailurePathLive_ThePoolIsTooSmallToRollBack(t *testing.T) {
	tests := []struct {
		name    string
		limit   int
		locked  bool
		wantErr string
	}{
		{
			name:   "two connections under the migration lock",
			limit:  2,
			locked: true,
			wantErr: `cannot run the migrations: the pool's open-connection limit is 2, and this run holds 3 connections at once: ` +
				`the migration lock's session, the session the migrations run on and one for the revision history; ` +
				`raise the limit to at least 3 with SetMaxOpenConns`,
		},
		{
			name:  "one connection without the migration lock",
			limit: 1,
			wantErr: `cannot run the migrations: the pool's open-connection limit is 1, and this run holds 2 connections at once: ` +
				`the session the migrations run on and one for the revision history; ` +
				`raise the limit to at least 2 with SetMaxOpenConns`,
		},
	}
	for _, engine := range callerPoolEngines {
		for _, tt := range tests {
			t.Run(engine.name+"/"+tt.name, func(t *testing.T) {
				c := qt.New(t)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				run := newCallerPoolRun(c, engine, 3)
				m := run.migrator(c, run.pool, "").WithTransactionMode(migrator.MigrationTxModeNone)
				c.Assert(m.MigrateUp(ctx), qt.IsNil)
				run.pool.SetMaxOpenConns(tt.limit)
				down := map[bool]*migrator.Migrator{true: m, false: m.WithoutMigrationLock()}[tt.locked]

				err := down.MigrateDown(ctx)

				c.Assert(err, qt.ErrorMatches, tt.wantErr)
				run.pool.SetMaxOpenConns(3)
				applied, err := m.GetAppliedMigrations(ctx)
				c.Assert(err, qt.IsNil)
				c.Assert(applied, qt.DeepEquals, []int64{1, 2})
			})
		}
	}
}

// A MySQL-family pool whose sessions select no database reaches a whole
// server, and a migration needs one database.
func TestConnectWithPool_FailurePathLive_NoDatabaseSelected(t *testing.T) {
	for _, engine := range callerPoolEngines[1:] {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			config, err := mysqldriver.ParseDSN(dbtarget.DriverDSN(c, engine.engine))
			c.Assert(err, qt.IsNil)
			config.DBName = ""
			run := &callerPoolRun{engine: engine}
			pool := run.open(c, config.FormatDSN(), 0)

			conn, err := dbschema.ConnectWithPool(context.Background(), pool, engine.dialect)

			c.Assert(err, qt.ErrorMatches, `the pool's sessions select no `+engine.dialect+
				` database: open the pool with a database selected`)
			c.Assert(conn, qt.IsNil)
		})
	}
}
