//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/catalog"
	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

// TestPostgresPooledProxyDescribesTheSameSchemaE2E is stokaro/ptah#1029's
// first acceptance criterion for the read half: Ptah connects to and inspects
// a database through a transaction-pooling proxy, and gets the same answer it
// gets directly.
//
// It is one server reached two ways, and the assertion is that the two
// descriptions agree. A pooler hands a client whichever backend is free
// between transactions, so anything the read left in a session -- a
// search_path, a temporary table, a prepared statement -- belongs to a backend
// the next statement may not get. A read that quietly depended on one would
// differ here and nowhere else.
func TestPostgresPooledProxyDescribesTheSameSchemaE2E(t *testing.T) {
	directURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	pooledURL := dbtarget.URL(t, dbtarget.PostgreSQLPooled)
	c := qt.New(t)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	table := fmt.Sprintf("pooled_read_%d", time.Now().UnixNano())
	direct, err := dbschema.ConnectToDatabase(ctx, directURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(direct)

	writer := direct.SchemaWriter()
	c.Assert(writer.ExecuteSQL(ctx,
		fmt.Sprintf("CREATE TABLE %s (id INTEGER PRIMARY KEY, title TEXT NOT NULL)", table)), qt.IsNil)
	defer func() {
		c.Check(writer.ExecuteSQL(context.WithoutCancel(ctx),
			fmt.Sprintf("DROP TABLE IF EXISTS %s", table)), qt.IsNil)
	}()

	pooled, err := dbschema.ConnectToDatabase(ctx, pooledURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(pooled)

	directSchema, err := dbschema.ReadSchemaWithSchemasContext(ctx, direct, []string{"public"})
	c.Assert(err, qt.IsNil)
	pooledSchema, err := dbschema.ReadSchemaWithSchemasContext(ctx, pooled, []string{"public"})
	c.Assert(err, qt.IsNil)

	// Non-vacuity first: the table this test created is in both reads, so two
	// empty descriptions cannot pass as agreement.
	c.Assert(pooledTableNames(pooledSchema), qt.Contains, table)
	c.Assert(pooledTableNames(directSchema), qt.DeepEquals, pooledTableNames(pooledSchema))
	c.Assert(pooledSchema.Tables, qt.DeepEquals, directSchema.Tables)
	c.Assert(pooledSchema.Constraints, qt.DeepEquals, directSchema.Constraints)
	c.Assert(pooledSchema.Indexes, qt.DeepEquals, directSchema.Indexes)
}

func pooledTableNames(schema *catalog.Database) []string {
	names := make([]string, 0, len(schema.Tables))
	for _, table := range schema.Tables {
		names = append(names, table.Name)
	}
	return names
}

// TestPostgresPooledProxyCarriesTheRefusedSearchPathE2E is stokaro/ptah#1029's
// third criterion: schema selection must not depend on a persistent backend
// session.
//
// A `?search_path=` on a PostgreSQL URL is a STARTUP parameter, and PgBouncer
// 1.25 refuses the connection outright rather than ignoring it:
//
//	FATAL: unsupported startup parameter: search_path (SQLSTATE 08P01)
//
// Nothing about the schema is wrong there. So Ptah reconnects without the
// parameter and lets the SERVER resolve the selection inside a transaction
// instead, which a pooler keeps on one backend. This asserts the result is the
// selection the URL named -- not the connection default the session would
// report for a URL it never received.
//
// The pooler is the one that refuses the parameter, and the driver alone is
// refused first: PgBouncer 1.26 applies search_path itself, and a test pointed
// at it passes without reaching the reconnect (stokaro/ptah#6893). The direct
// connection with the identical URL is the control, and the assertion is that
// the two agree. A carry that resolved to `public` would pass a test that only
// checked the connection succeeded.
func TestPostgresPooledProxyCarriesTheRefusedSearchPathE2E(t *testing.T) {
	directURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	pooledURL := dbtarget.URL(t, dbtarget.PostgreSQLRefusingPool)
	pooledDSN := dbtarget.DriverDSN(t, dbtarget.PostgreSQLRefusingPool)
	c := qt.New(t)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	schema := fmt.Sprintf("pooled_sp_%d", time.Now().UnixNano())
	direct, err := dbschema.ConnectToDatabase(ctx, directURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(direct)

	writer := direct.SchemaWriter()
	c.Assert(writer.ExecuteSQL(ctx, fmt.Sprintf("CREATE SCHEMA %s", schema)), qt.IsNil)
	defer func() {
		c.Check(writer.ExecuteSQL(context.WithoutCancel(ctx),
			fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema)), qt.IsNil)
	}()

	// pgx joins one failure per address a host name resolves to, one per
	// line, so the pattern spans lines.
	c.Assert(driverPing(c, withSearchPath(c, pooledDSN, schema)), qt.ErrorMatches,
		`(?s).*unsupported startup parameter: search_path.*`)

	pooled, err := dbschema.ConnectToDatabase(ctx, withSearchPath(c, pooledURL, schema))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(pooled)

	selected, err := dbschema.ConnectToDatabase(ctx, withSearchPath(c, directURL, schema))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(selected)

	c.Assert(pooled.Info().Schema, qt.Equals, schema)
	c.Assert(pooled.Info().Schema, qt.Equals, selected.Info().Schema)
}

// unsettableSearchPaths are search_path values a pooler cannot apply with an
// unquoted SET, each beside the schema the server folds it to.
var unsettableSearchPaths = []struct {
	name   string
	value  string
	schema string
}{
	{name: "a plus sign", value: "ptah_pooled+sp", schema: "ptah_pooled+sp"},
	{name: "upper case and a hyphen", value: "Ptah_Pooled-SP", schema: "ptah_pooled-sp"},
	{name: "a reserved word", value: "user", schema: "user"},
}

// TestPostgresPooledProxySelectsASchemaItCannotSetAsWrittenE2E selects, through
// a pooler that applies search_path itself, a schema whose name an unquoted SET
// does not read.
//
// PgBouncer 1.26 tracks search_path and applies a client's value as `SET
// search_path=<value>` on the backend it lends. `ptah_pooled+sp` is a syntax
// error there, so the pooler closes the client, which the driver alone shows.
// Ptah sends such an entry as the quoted identifier the server folds it to,
// and the selection is the schema the direct connection with the identical URL
// selects (stokaro/ptah#6893).
func TestPostgresPooledProxySelectsASchemaItCannotSetAsWrittenE2E(t *testing.T) {
	directURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	pooledURL := dbtarget.URL(t, dbtarget.PostgreSQLPooled)
	pooledDSN := dbtarget.DriverDSN(t, dbtarget.PostgreSQLPooled)
	for _, path := range unsettableSearchPaths {
		t.Run(path.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			direct, err := dbschema.ConnectToDatabase(ctx, directURL)
			c.Assert(err, qt.IsNil)
			defer dbschema.CloseAndWarn(direct)
			writer := direct.SchemaWriter()
			quoted := `"` + path.schema + `"`
			c.Assert(writer.ExecuteSQL(ctx, "DROP SCHEMA IF EXISTS "+quoted+" CASCADE"), qt.IsNil)
			c.Assert(writer.ExecuteSQL(ctx, "CREATE SCHEMA "+quoted), qt.IsNil)
			defer func() {
				c.Check(writer.ExecuteSQL(context.WithoutCancel(ctx), "DROP SCHEMA IF EXISTS "+quoted+" CASCADE"), qt.IsNil)
			}()

			c.Assert(driverPing(c, withSearchPath(c, pooledDSN, path.value)), qt.IsNotNil)

			pooled, err := dbschema.ConnectToDatabase(ctx, withSearchPath(c, pooledURL, path.value))
			c.Assert(err, qt.IsNil)
			defer dbschema.CloseAndWarn(pooled)
			selected, err := dbschema.ConnectToDatabase(ctx, withSearchPath(c, directURL, path.value))
			c.Assert(err, qt.IsNil)
			defer dbschema.CloseAndWarn(selected)

			c.Assert(pooled.Info().Schema, qt.Equals, path.schema)
			c.Assert(selected.Info().Schema, qt.Equals, path.schema)
		})
	}
}

// driverPing connects to address with the driver alone and pings it, so the
// answer is the pooler's, before anything Ptah does about it.
func driverPing(c *qt.C, address string) error {
	c.Helper()
	db, err := sql.Open("pgx", address)
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(db.Close(), qt.IsNil) }()
	return db.PingContext(c.Context())
}

// TestPostgresPooledProxyRefusesASchemaThatDoesNotExistE2E is the other half of
// the carry, and the one that would otherwise pass silently.
//
// The session answer being carried is the refusal too: a URL naming a schema
// the database does not have is rejected rather than folded back to `public`,
// which is stokaro/ptah#1198's failure. A carry that skipped the resolution
// would connect happily and leave the writer owning the wrong schema.
func TestPostgresPooledProxyRefusesASchemaThatDoesNotExistE2E(t *testing.T) {
	pooledURL := dbtarget.URL(t, dbtarget.PostgreSQLRefusingPool)
	c := qt.New(t)

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	absent := fmt.Sprintf("pooled_absent_%d", time.Now().UnixNano())

	_, err := dbschema.ConnectToDatabase(ctx, withSearchPath(c, pooledURL, absent))

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "which does not exist in this database")
	c.Assert(err.Error(), qt.Contains, absent)
}

// TestPostgresPooledProxyExplainsAParameterItCannotCarryE2E is stokaro/ptah#1029's
// eighth criterion, on the refusals that remain refusals.
//
// The schema selection is carried because Ptah knows what it was for. Every
// other startup parameter is the operator's, and dropping one silently would
// run their command under settings they did not ask for. So it stays a failure,
// and the message says which parameter and whose configuration refused it.
//
// Measured against PgBouncer 1.25.2 in transaction mode: `statement_timeout`
// and `default_transaction_isolation` are outside its allow-list and produce
// the same 08P01; `TimeZone` and `application_name` are inside it and connect.
func TestPostgresPooledProxyExplainsAParameterItCannotCarryE2E(t *testing.T) {
	pooledURL := dbtarget.URL(t, dbtarget.PostgreSQLPooled)
	c := qt.New(t)

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	working, err := dbschema.ConnectToDatabase(ctx, pooledURL)
	c.Assert(err, qt.IsNil)
	dbschema.CloseAndWarn(working)

	_, err = dbschema.ConnectToDatabase(ctx, withParameter(c, pooledURL, "statement_timeout", "5000"))

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, `carries the startup parameter "statement_timeout"`)
	// The server's own words survive, so nobody has to take Ptah's account of
	// the failure on trust.
	c.Assert(err.Error(), qt.Contains, "unsupported startup parameter")
}

// withSearchPath selects a schema the way an operator does.
func withSearchPath(c *qt.C, address, schema string) string {
	c.Helper()
	return withParameter(c, address, "search_path", schema)
}

// withParameter puts one query parameter on a URL, which pgx sends in the
// startup packet.
func withParameter(c *qt.C, address, name, value string) string {
	c.Helper()
	parsed, err := url.Parse(address)
	c.Assert(err, qt.IsNil)
	query := parsed.Query()
	query.Set(name, value)
	parsed.RawQuery = query.Encode()
	return parsed.String()
}
