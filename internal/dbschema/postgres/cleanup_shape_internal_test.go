package postgres

// White-box testing required: the cleanup query is assembled from an unexported
// template and never leaves the package, so no exported call reports which
// shape a given server gets.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbschema/dbtest"
)

// viewOrderingRow is one server shape and what its cleanup query may contain.
type viewOrderingRow struct {
	name          string
	shape         viewOrderingShape
	wantRecursive bool
	wantViewWalk  bool
}

func TestApplyViewOrderingShapeMatchesTheServer(t *testing.T) {
	rows := []viewOrderingRow{{
		name:          "a server that accepts a recursive catalog CTE",
		shape:         recursiveViewOrdering,
		wantRecursive: true,
		wantViewWalk:  true,
	}, {
		// A catalog that is an emulation may prepend its own WITH to a
		// catalog query, which merges only when the query's WITH is not
		// RECURSIVE. The walk goes with it: it reads pg_rewrite.
		name:          "a server that does not",
		shape:         flatViewOrdering,
		wantRecursive: false,
		wantViewWalk:  false,
	}}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			query := applyViewOrderingShape(
				"WITH {{RECURSIVE}} a AS ({{VIEW_DEPENDENCIES}}), b AS (x {{VIEW_DEPTH_RECURSION}})",
				row.shape)

			c.Assert(strings.Contains(query, "RECURSIVE"), qt.Equals, row.wantRecursive)
			c.Assert(strings.Contains(query, "pg_rewrite"), qt.Equals, row.wantViewWalk)
			c.Assert(query, qt.Not(qt.Contains), "{{")
		})
	}
}

// collectedQueryFor runs the real assembly path and returns the SQL that would
// reach the server. Asserting on applyViewOrderingShape alone proves the helper
// works, not that collectAllObjects asks it for the right shape -- a call site
// hard-coded to `true` passes that weaker test.
func collectedQueryFor(t *testing.T, caps capability.Capabilities) string {
	t.Helper()
	runner := newRecordingRunner(t)
	writer := NewPostgreSQLWriterForRunnerWithCapabilities(runner, "public", "", caps)
	_, _ = writer.collectAllObjects(
		context.Background(), runner, postgresSchemaCleanupScope([]string{"public"}, nil), postgresCleanupCapabilities{})
	return lastRecordedQuery
}

func TestCollectAllObjectsAsksForTheShapeTheServerAccepts(t *testing.T) {
	c := qt.New(t)

	flat := collectedQueryFor(t, capability.Postgres16().With(capability.CatalogRecursiveCTE, false))
	c.Assert(flat, qt.Not(qt.Contains), "RECURSIVE")
	c.Assert(flat, qt.Not(qt.Contains), "pg_rewrite")

	postgres := collectedQueryFor(t, capability.Postgres16())
	c.Assert(postgres, qt.Contains, "RECURSIVE")
	c.Assert(postgres, qt.Contains, "pg_rewrite")
}

// TestCollectAllObjectsDropsPoliciesWhereTheServerHasThem reads the query a
// cleanup sends. A server that models row-level security is asked for the
// policies of the managed tables, each dropped through its table, so a policy
// that reads another relation does not hold that relation back. A server
// without the key has no pg_policy to read.
func TestCollectAllObjectsDropsPoliciesWhereTheServerHasThem(t *testing.T) {
	rows := []struct {
		name string
		caps capability.Capabilities
		want bool
	}{
		{name: "postgres", caps: capability.Postgres16(), want: true},
		{name: "cockroachdb", caps: capability.CockroachDB26(), want: true},
		{name: "yugabytedb", caps: capability.YugabyteDB25(), want: true},
		{name: "a server without row-level security", caps: capability.Postgres16().With(capability.RowLevelSecurity, false), want: false},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			query := collectedQueryFor(t, row.caps)

			c.Assert(strings.Contains(query, "FROM pg_policy pol"), qt.Equals, row.want)
			c.Assert(strings.Contains(query, "DROP POLICY IF EXISTS %I ON %I.%I"), qt.Equals, row.want)
			c.Assert(query, qt.Not(qt.Contains), "{{")
		})
	}
}

// TestCollectAllObjectsKeepsTheKeptExtensionsPolicies reads the realm query,
// which leaves out what a kept extension owns: the policies of an extension's
// table stay with the table.
func TestCollectAllObjectsKeepsTheKeptExtensionsPolicies(t *testing.T) {
	c := qt.New(t)
	runner := newRecordingRunner(t)
	writer := NewPostgreSQLWriterForRunnerWithCapabilities(runner, "public", "", capability.Postgres16())

	_, _ = writer.collectAllObjects(context.Background(), runner,
		postgresDatabaseCleanupScope([]string{"public"}, []string{"hstore"}), postgresCleanupCapabilities{})

	policies, _, found := strings.Cut(lastRecordedQuery[strings.Index(lastRecordedQuery, "FROM pg_policy pol"):], "UNION ALL")
	c.Assert(found, qt.IsTrue)
	c.Assert(policies, qt.Contains, "WHERE NOT EXISTS")
	c.Assert(policies, qt.Contains, "owned.classid = 'pg_class'::regclass")
	c.Assert(policies, qt.Contains, "owned.objid = c.oid")
}

// versionOnly answers SELECT version() with version and refuses every other
// query, so a cleanup stops at its first catalog read, inside its transaction
// where it took one.
func versionOnly(version string) dbtest.QueryHandler {
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		if query != "SELECT version()" {
			return dbtest.QueryResult{}, errors.New("no catalog behind this fake")
		}
		return dbtest.QueryResult{Columns: []string{"version"}, Rows: [][]driver.Value{{version}}}, nil
	}
}

func TestDropAllTablesTakesATransactionOnlyWhereTheServerAcceptsDDLInOne(t *testing.T) {
	rows := []struct {
		name       string
		version    string
		caps       capability.Capabilities
		wantBegins int
	}{
		{name: "postgres takes one", version: "PostgreSQL 16.4", caps: capability.Postgres16(), wantBegins: 1},
		// A server that refuses DDL inside an explicit transaction is not
		// asked for one, because asking cannot work.
		{name: "a server without DDL in a transaction does not", version: "PostgreSQL 16.4", caps: capability.Postgres16().With(capability.DDLInsideTransaction, false), wantBegins: 0},
		// YugabyteDB takes the statement inside one and commits it on its own,
		// so the transaction holds a catalog snapshot and none of the drops.
		{name: "yugabytedb does not", version: "PostgreSQL 15.12-YB-2026.1.2.0-b0", caps: capability.YugabyteDB25(), wantBegins: 0},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, versionOnly(row.version))
			writer := NewPostgreSQLWriterForRunnerWithCapabilities(db.SQL, "public", "", row.caps)

			err := writer.DropAllTables(context.Background())

			c.Assert(err, qt.ErrorMatches, `(?s).*no catalog behind this fake.*`)
			c.Assert(db.BeginCount(), qt.Equals, row.wantBegins)
		})
	}
}

func TestCollectAllObjectsKeepsTheRecursiveShapeForPostgres(t *testing.T) {
	c := qt.New(t)

	// The default constructor is used wherever the dialect is not known, and
	// every real PostgreSQL-family server takes the recursive shape.
	writer := NewPostgreSQLWriterForRunner(nil, "public")

	c.Assert(writer.caps.Has(capability.CatalogRecursiveCTE), qt.IsTrue)
	c.Assert(writer.caps.Has(capability.DDLInsideTransaction), qt.IsTrue)
	// And every key that gates a branch, so its cleanup drops policies too.
	c.Assert(writer.caps.Has(capability.RowLevelSecurity), qt.IsTrue)
}

func TestWriterWithCapabilitiesCarriesTheServersAnswer(t *testing.T) {
	c := qt.New(t)

	writer := NewPostgreSQLWriterForRunnerWithCapabilities(nil, "public", "",
		capability.Postgres16().With(capability.DDLInsideTransaction, false).With(capability.CatalogRecursiveCTE, false))

	// Both are what drive the two cleanup shapes, and the writer keeps the
	// answers it was handed rather than the PostgreSQL defaults.
	c.Assert(writer.caps.Has(capability.DDLInsideTransaction), qt.IsFalse)
	c.Assert(writer.caps.Has(capability.CatalogRecursiveCTE), qt.IsFalse)
}

// lastRecordedQuery is what recordingRunner saw. The cleanup query is built and
// handed to the connection in one call, so capturing it is enough.
var lastRecordedQuery string

// recordingRunner captures the SQL and delegates to a real *sql.DB pointed at a
// closed port.
//
// Returning a hand-made nil *sql.Row is not an option: Scan dereferences it.
// A real handle produces a genuine connection error, which is what every caller
// here is written to expect.
type recordingRunner struct{ db *sql.DB }

func newRecordingRunner(t *testing.T) recordingRunner {
	t.Helper()
	db, err := sql.Open("pgx", "postgres://127.0.0.1:1/none?sslmode=disable&connect_timeout=1")
	if err != nil {
		t.Fatalf("open recording handle: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return recordingRunner{db: db}
}

func (r recordingRunner) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	lastRecordedQuery = query
	return r.db.QueryContext(ctx, query, args...)
}

func (r recordingRunner) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	lastRecordedQuery = query
	return r.db.ExecContext(ctx, query, args...)
}

func (r recordingRunner) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	lastRecordedQuery = query
	return r.db.QueryRowContext(ctx, query, args...)
}

func (r recordingRunner) BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	return r.db.BeginTx(ctx, opts)
}

func (r recordingRunner) Exec(query string, args ...any) (sql.Result, error) {
	lastRecordedQuery = query
	return r.db.Exec(query, args...)
}

func (r recordingRunner) Query(query string, args ...any) (*sql.Rows, error) {
	lastRecordedQuery = query
	return r.db.Query(query, args...)
}

func (r recordingRunner) QueryRow(query string, args ...any) *sql.Row {
	lastRecordedQuery = query
	return r.db.QueryRow(query, args...)
}

func TestCleanupRoutineDependencies(t *testing.T) {
	c := qt.New(t)
	postgres := collectedQueryFor(t, capability.Postgres16())
	c.Assert(postgres, qt.Contains, "FROM pg_catalog.pg_attrdef ad")
	c.Assert(postgres, qt.Contains, "format('ALTER TABLE %I.%I ALTER COLUMN %I DROP DEFAULT', n.nspname, c.relname, a.attname)")
	c.Assert(postgres, qt.Contains, "con.contype = 'c' AND con.conislocal")
	c.Assert(postgres, qt.Contains, "JOIN managed_namespaces mn ON mn.oid = p.pronamespace")
	c.Assert(postgres, qt.Not(qt.Contains), "{{")
	flat := collectedQueryFor(t, capability.Postgres16().With(capability.Functions, false).With(capability.Procedures, false))
	c.Assert(flat, qt.Not(qt.Contains), "pg_attrdef")
	c.Assert(flat, qt.Not(qt.Contains), "con.conislocal")
}
