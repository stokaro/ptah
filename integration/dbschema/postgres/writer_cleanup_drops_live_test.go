//go:build integration

package postgres_test

import (
	"context"
	"database/sql"
	"regexp"
	"slices"
	"sync"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbschema/postgres"
	"ptah.run/internal/dbtarget"
)

// dropLog records the objects the sent statements drop, as `KIND name`.
type dropLog struct {
	mu    sync.Mutex
	drops []string
}

var sentDrop = regexp.MustCompile(`DROP (TABLE|INDEX|SEQUENCE|MATERIALIZED VIEW) IF EXISTS "?public"?\."?(\w+)"?`)

// TraceQueryStart records the drop data.SQL holds.
func (l *dropLog) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, drop := range sentDrop.FindAllStringSubmatch(data.SQL, -1) {
		l.drops = append(l.drops, drop[1]+" "+drop[2])
	}
	return ctx
}

// TraceQueryEnd does nothing: a refused drop cost its round trip too.
func (l *dropLog) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// cleanupServers are the members of the family a cleanup runs on, each with
// the dialect and the capabilities its writer is built with.
var cleanupServers = []struct {
	dialect string
	engine  dbtarget.Engine
	caps    capability.Capabilities
}{
	{dialect: platform.Postgres, engine: dbtarget.PostgreSQL, caps: capability.Postgres18()},
	{dialect: platform.YugabyteDB, engine: dbtarget.YugabyteDB, caps: capability.ForDialect(platform.YugabyteDB)},
	{dialect: platform.CockroachDB, engine: dbtarget.CockroachDB, caps: capability.ForDialect(platform.CockroachDB)},
}

// TestWriterDropAllTables_LiveSkipsWhatWentWithItsTable empties a schema whose
// tables hold indexes, constraints and identity columns. The server drops all
// of them with their tables, so the cleanup sends a drop for each table and
// for what stands on its own. Sent for each index and owned sequence as well,
// the drops are most of what a cleanup costs over a slow link.
func TestWriterDropAllTables_LiveSkipsWhatWentWithItsTable(t *testing.T) {
	for _, server := range cleanupServers {
		t.Run(server.dialect, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			rawURL := requirePostgresWriterFamilyLiveURL(c, server.engine)
			database := newPostgresWriterLiveDatabase(c, ctx, rawURL)
			defer database.cleanup()
			_, err := database.db.ExecContext(ctx, `CREATE SEQUENCE shared;
CREATE TABLE users (id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY, email text UNIQUE, n int);
CREATE INDEX users_n ON users (n);
CREATE TABLE orders (id bigint PRIMARY KEY, ref int REFERENCES users (id), n bigint DEFAULT nextval('shared'));
CREATE INDEX orders_n ON orders (n);
CREATE SEQUENCE orders_owned OWNED BY orders.n;
CREATE MATERIALIZED VIEW stats AS SELECT id FROM users;
CREATE INDEX stats_id ON stats (id)`)
			c.Assert(err, qt.IsNil)
			log, db := openTraced(c, rawURL, database.name)
			defer db.Close()

			err = postgres.NewPostgreSQLWriterForRunnerWithCapabilities(db, "public", server.dialect, server.caps).DropAllTables(ctx)

			c.Assert(err, qt.IsNil)
			slices.Sort(log.drops)
			c.Assert(log.drops, qt.DeepEquals, []string{"MATERIALIZED VIEW stats", "SEQUENCE shared", "TABLE orders", "TABLE users"})
			var left int
			c.Assert(db.QueryRowContext(ctx, `SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
				WHERE n.nspname = 'public'`).Scan(&left), qt.IsNil)
			c.Assert(left, qt.Equals, 0)
		})
	}
}

// openTraced opens the named database of the server rawURL reaches, and
// returns the log of what the connections drop. The caller closes the
// database.
func openTraced(c *qt.C, rawURL, database string) (*dropLog, *sql.DB) {
	c.Helper()
	config, err := pgx.ParseConfig(rawURL)
	c.Assert(err, qt.IsNil)
	log := &dropLog{}
	config.Database, config.Tracer = database, log
	return log, stdlib.OpenDB(*config)
}

// TestWriterDropAllTables_LiveNamesWhatHoldsAnObject_FailurePath names the view
// outside the cleaned schema that holds a table. PostgreSQL and YugabyteDB
// answer that other objects depend on the table and name them in the detail of
// the error alone.
func TestWriterDropAllTables_LiveNamesWhatHoldsAnObject_FailurePath(t *testing.T) {
	for _, server := range cleanupServers[:2] {
		t.Run(server.dialect, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			database := newPostgresWriterLiveDatabase(c, ctx, requirePostgresWriterFamilyLiveURL(c, server.engine))
			defer database.cleanup()
			_, err := database.db.ExecContext(ctx, `CREATE TABLE public.w1 (id int, a int);
CREATE SCHEMA app;
CREATE VIEW app.v AS SELECT a FROM public.w1`)
			c.Assert(err, qt.IsNil)

			err = postgres.NewPostgreSQLWriterForRunnerWithCapabilities(database.db, "public", server.dialect, server.caps).DropAllTables(ctx)

			c.Assert(err, qt.ErrorMatches, `(?s).*failed to drop table w1 \(view app\.v depends on table w1\).*`)
		})
	}
}
