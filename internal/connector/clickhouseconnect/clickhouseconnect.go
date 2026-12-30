// Package clickhouseconnect connects to ClickHouse through clickhouse-go's
// database/sql driver.
package clickhouseconnect

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"net/url"
	"slices"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/clickhousereadfailure"
	"ptah.run/internal/connector"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/sqlrunner"
)

// Registrations registers the service under ClickHouse.
func Registrations() []connector.Registration {
	return []connector.Registration{{Dialect: platform.ClickHouse, Service: Service{}}}
}

// Service is ClickHouse's connector.
type Service struct {
	connector.Base
}

// Open opens the pool through clickhouse-go, behind a connector that names
// the limit stopping any read of the pool: the clean check, the shadow catalog
// read, the revision reads and the cleanup listing each read through it, and
// none of them has to remember the hint ([clickhousereadfailure.Connector]).
func (Service) Open(ctx context.Context, request connector.Request) (*connector.Pool, error) {
	if parsed, err := url.Parse(request.URL); err == nil && parsed.Query().Get("mode") == "cluster" {
		return nil, fmt.Errorf("clickhouse: mode=cluster requires a cluster name. Remove the URL mode and set diff \"clickhouse\" { cluster { name = \"{cluster}\" } } in atlas.hcl")
	}
	dsn := convertClickHouseURL(request.URL)
	registered, err := connector.OpenDB(request.Dialect.Driver, dsn)
	if err != nil {
		return nil, err
	}
	// sql.Open connects nothing, so the pool it returns serves only to
	// reach the driver registered under the dialect's name.
	clickhouseDriver := registered.Driver()
	_ = registered.Close()
	db := sql.OpenDB(clickhousereadfailure.Connector(
		clickhouseDriver, dsn, clickhousereadfailure.FromURL(urlSettings(request.URL)),
	))
	if err := connector.Ping(ctx, db); err != nil {
		return nil, err
	}
	return &connector.Pool{DB: db}, nil
}

// convertClickHouseURL normalizes a ClickHouse connection URL into the form
// expected by the clickhouse-go/v2 driver's database/sql registration.
//
// The driver accepts either the canonical `clickhouse://user:pass@host:port/db`
// URL form or the legacy DSN form. We canonicalize to the URL form and pass
// the query parameters through unchanged. If the input cannot be parsed as a
// URL we return it as-is so the driver can produce its own (likely better)
// error message.
func convertClickHouseURL(dbURL string) string {
	parsed, err := url.Parse(dbURL)
	if err != nil {
		return dbURL
	}
	if parsed.Scheme == "" {
		return dbURL
	}
	// The driver registers as the lowercase scheme "clickhouse". Normalize.
	parsed.Scheme = "clickhouse"
	return parsed.String()
}

// urlSettings names the query parameters of dbURL that clickhouse-go sends
// as settings, sorted. The driver's own DSN parser decides, since a second
// list of its parameters would stop agreeing with the driver when it learns
// another one.
func urlSettings(dbURL string) []string {
	options, err := clickhousedriver.ParseDSN(convertClickHouseURL(dbURL))
	if err != nil {
		return nil
	}
	return slices.Sorted(maps.Keys(options.Settings))
}

// Describe reads the version and the database of the session: the one the URL
// selects, or the user's default when the URL names none.
func (Service) Describe(
	ctx context.Context,
	opened *connector.Pool,
	request connector.Request,
	info catalog.ServerInfo,
) (catalog.ServerInfo, error) {
	db := opened.DB
	var version string
	if err := db.QueryRowContext(ctx, "SELECT version()").Scan(&version); err != nil {
		annotated := clickhousereadfailure.Annotate(err, clickhousereadfailure.FromURL(urlSettings(request.URL)))
		return info, fmt.Errorf("failed to get ClickHouse version: %w", annotated)
	}
	info.Version = version
	if request.URL != "" {
		parsed, err := url.Parse(request.URL)
		if err != nil {
			return info, fmt.Errorf("invalid ClickHouse URL")
		}
		if (parsed.Path == "" || parsed.Path == "/") && parsed.Query().Get("database") == "" {
			info.Schema = ""
			info.WholeServer = true
			info.IdentifierSemantics.DefaultSchema = ""
			return info, nil
		}
	}

	// Asked of the server rather than read off the URL path: clickhouse-go
	// lets the database query parameter override the path, and the database
	// Ptah reads and cleans has to be the one its statements run in.
	var dbName string
	if err := db.QueryRowContext(ctx, "SELECT currentDatabase()").Scan(&dbName); err != nil {
		return info, fmt.Errorf("failed to get current ClickHouse database name: %w", err)
	}
	info.Schema = dbName
	// A ClickHouse database is a schema, and no static rule names the
	// connected one -- the same shape as the MySQL family.
	info.IdentifierSemantics.DefaultSchema = info.Schema
	return info, nil
}

// NewReader returns the ClickHouse reader. Capabilities and version travel
// with it so that roles and grants are read only where RoleManagement says
// they exist, and so the diagnostic can name the server it read. Without them
// a live ClickHouse would describe no RBAC at all and every declared role
// would be planned again on every run (stokaro/ptah#1025).
func (Service) NewReader(_ *connector.Pool, info catalog.ServerInfo, runner sqlrunner.Runner) catalog.SchemaReader {
	reader := clickhouse.NewClickHouseReaderWithCapabilities(runner, info.Schema, info.Version, info.Capabilities)
	if info.WholeServer {
		reader.ReadServer()
	}
	return reader
}

// NewWriter returns the ClickHouse writer. The capabilities travel with it for
// the reason they travel with the reader: the realm-cleanup gate is a
// capability question, and resolving it here means the banner is read once
// (stokaro/ptah#916).
func (Service) NewWriter(_ *connector.Pool, info catalog.ServerInfo, runner sqlrunner.Runner, _ *sql.Conn) catalog.SchemaWriter {
	return clickhouse.NewClickHouseWriterForRunnerWithCapabilities(runner, info.Schema, info.Capabilities)
}

// Transactional answers false: clickhouse-go's database/sql driver does not
// implement transactions, so an isolated query runs directly on its
// disposable session.
func (Service) Transactional() bool { return false }
