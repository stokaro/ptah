// Package mssqlconnect connects to SQL Server through go-mssqldb.
package mssqlconnect

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"slices"
	"strings"

	_ "github.com/microsoft/go-mssqldb" // registers the SQL Server driver with database/sql

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/connector"
	"ptah.run/internal/dbschema/mssql"
	"ptah.run/internal/sqlrunner"
)

// Registrations registers the service under SQL Server.
func Registrations() []connector.Registration {
	return []connector.Registration{{Dialect: platform.SQLServer, Service: Service{}}}
}

// Service is SQL Server's connector.
type Service struct {
	connector.Base
}

// legacyDriverName is the second name go-mssqldb registers its driver type
// under, with statement-text processing.
const legacyDriverName = "mssql"

// Adopt borrows a pool opened under the driver name "sqlserver". go-mssqldb
// registers the same driver type a second time as "mssql", and a pool opened
// under that name rewrites ? and $n in statement text into parameters, so a
// migration that writes a money literal such as $1.00 would run as other SQL.
func (Service) Adopt(ctx context.Context, db *sql.DB, request connector.Request) (*connector.Pool, error) {
	legacy, err := connector.OpenedAs(db, legacyDriverName)
	if err != nil {
		return nil, err
	}
	if legacy {
		return nil, fmt.Errorf(
			"the pool was opened under the driver name %q, which rewrites ? and $n in statement text into parameters: open it under %q",
			legacyDriverName, request.Dialect.Driver,
		)
	}
	return connector.AdoptPool(ctx, db, request.Dialect.Name, request.Dialect.Driver)
}

// Open opens the pool through go-mssqldb.
func (Service) Open(ctx context.Context, request connector.Request) (*connector.Pool, error) {
	if _, err := atlasurl.DatabaseMode(request.URL); err != nil {
		return nil, &connector.InvalidURLError{Cause: err}
	}
	db, err := openSQLServer(request)
	if err != nil {
		return nil, err
	}
	if err := connector.Ping(ctx, db); err != nil {
		return nil, err
	}
	return &connector.Pool{DB: db}, nil
}

// openSQLServer selects Entra authentication before opening the pool. The
// ordinary driver accepts a fedauth query without obtaining a token.
func openSQLServer(request connector.Request) (*sql.DB, error) {
	dsn, entra, err := loginURL(request.URL)
	if err != nil {
		return nil, &connector.InvalidURLError{Cause: err}
	}
	if !entra {
		return connector.OpenDB(request.Dialect.Driver, dsn)
	}
	return openEntra(dsn, sql.Drivers())
}

func loginURL(raw string) (string, bool, error) {
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", false, fmt.Errorf("invalid SQL Server URL")
	}
	query, err := url.ParseQuery(parsed.RawQuery)
	if err != nil {
		return "", false, fmt.Errorf("invalid SQL Server query")
	}
	method := ""
	for key, values := range query {
		if !strings.EqualFold(key, "fedauth") {
			continue
		}
		if method != "" || len(values) != 1 || strings.TrimSpace(values[0]) == "" {
			return "", false, fmt.Errorf("fedauth requires a single nonempty method")
		}
		method = strings.TrimSpace(values[0])
		query.Del(key)
	}
	if method == "" {
		if !strings.EqualFold(parsed.Scheme, "azuresql") {
			return convertSQLServerURL(raw), false, nil
		}
		method = "ActiveDirectoryDefault"
	}
	// Do not pass an unsupported workflow to a driver that might select SQL
	// authentication instead. Preserve the token in the URL password field.
	for _, name := range []string{"ActiveDirectoryDefault", "ActiveDirectoryServicePrincipalAccessToken",
		"ActiveDirectoryManagedIdentity", "ActiveDirectoryMSI", "ActiveDirectoryServicePrincipal", "ActiveDirectoryApplication"} {
		if strings.EqualFold(name, method) {
			query.Set("fedauth", name)
			parsed.RawQuery = query.Encode()
			return convertSQLServerURL(parsed.String()), true, nil
		}
	}
	return "", false, fmt.Errorf("unsupported SQL Server fedauth method %q", method)
}

// convertSQLServerURL spells the scheme as the one go-mssqldb reads and takes
// out the `schema` parameter, which is Ptah's rather than the driver's.
func convertSQLServerURL(dbURL string) string {
	parsed, err := url.Parse(dbURL)
	if err != nil || parsed.Scheme == "" {
		return dbURL
	}
	parsed.Scheme = platform.SQLServer
	query := parsed.Query()
	query.Del("schema")
	query.Del("mode")
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

// Describe reads the version, the collation CATALOG_DEFAULT applies, which
// decides how the catalog compares identifiers, and the schema: the one the
// URL's `schema` parameter names, or else the default schema of the
// connection's database user, which SCHEMA_NAME() returns. The server
// creates a name written without a schema there, so a plan that writes one
// is compared in the schema that holds it: for a user whose default schema
// is `app`, an unqualified CREATE FUNCTION f lands in app.f, and a comparison
// that read only dbo would plan the function again on every run. A user with
// no default schema is in `dbo`, as the server answers for it.
//
// The parameter does not move where the server creates such a name: no
// session setting does on SQL Server. Where it names another schema than the
// user's default one, as the server compares the two names, Describe records
// the default one as [catalog.ServerInfo.UnqualifiedSchema], and a comparison
// refuses a declaration that writes a name without a schema.
func (Service) Describe(
	ctx context.Context,
	opened *connector.Pool,
	request connector.Request,
	info catalog.ServerInfo,
) (catalog.ServerInfo, error) {
	db := opened.DB
	var version string
	if err := db.QueryRowContext(ctx, "SELECT @@VERSION").Scan(&version); err != nil {
		return info, fmt.Errorf("failed to get SQL Server version: %w", err)
	}
	info.Version = version
	var catalogCollation string
	// Inspect the collation applied by CATALOG_DEFAULT directly. The
	// sys.databases catalog_collation columns are Azure SQL Database-only.
	const catalogSemanticsQuery = `
SELECT
    COALESCE(CONVERT(
        nvarchar(128),
        SQL_VARIANT_PROPERTY(
            CONVERT(nvarchar(1), N'x') COLLATE CATALOG_DEFAULT,
            'Collation'
        )
    ), N'')`
	if err := db.QueryRowContext(ctx, catalogSemanticsQuery).Scan(&catalogCollation); err != nil {
		return info, fmt.Errorf("failed to get SQL Server catalog identifier semantics: %w", err)
	}
	named := request.Parsed.Query().Get("schema")
	// SCHEMA_ID() is NULL for a user with no default schema, whose
	// unqualified names the server creates in dbo.
	var defaultSchema sql.NullString
	var namedIsDefault bool
	if err := db.QueryRowContext(ctx,
		"SELECT SCHEMA_NAME(), CONVERT(bit, CASE WHEN SCHEMA_ID(@p1) = COALESCE(SCHEMA_ID(), 1) THEN 1 ELSE 0 END)",
		named,
	).Scan(&defaultSchema, &namedIsDefault); err != nil {
		return info, fmt.Errorf("failed to get the SQL Server default schema: %w", err)
	}
	unqualified := cmp.Or(defaultSchema.String, "dbo")
	info.Schema = cmp.Or(named, unqualified)
	if named != "" && !namedIsDefault {
		info.UnqualifiedSchema = unqualified
	}
	// Ptah's own tables stay where the URL, or else dbo, puts them. The
	// account's default schema must not move them: a database migrated as sa
	// keeps its history in dbo, and an account whose default schema is app
	// would read an empty history in app and run every migration again.
	info.MetadataSchema = cmp.Or(named, "dbo")
	info.IdentifierSemantics = identifier.ForSQLServerCatalog(catalogCollation)
	info.IdentifierSemantics.DefaultSchema = info.Schema
	// The server resolves a table written without a schema in the user's
	// default schema and then in dbo, whatever schema the URL names: measured
	// on SQL Server 2025, a login whose default schema is app reads
	// REFERENCES u as app.u where app holds a u, and as dbo.u where it does
	// not.
	info.IdentifierSemantics.SearchPath = slices.Compact([]string{unqualified, "dbo"})
	return info, nil
}

// NewReader returns the SQL Server reader.
func (Service) NewReader(_ *connector.Pool, info catalog.ServerInfo, runner sqlrunner.Runner) catalog.SchemaReader {
	if database, _ := atlasurl.DatabaseMode(info.URL); database {
		return mssql.NewDatabaseReader(runner, info.Schema)
	}
	return mssql.NewSQLServerReader(runner, info.Schema)
}

// NewWriter returns the SQL Server writer.
func (Service) NewWriter(_ *connector.Pool, info catalog.ServerInfo, runner sqlrunner.Runner, _ *sql.Conn) catalog.SchemaWriter {
	return mssql.NewSQLServerWriterForRunner(runner, info.Schema)
}

// TransactionIdentity names the transaction tx runs in by
// CURRENT_TRANSACTION_ID() and the session's @@TRANCOUNT. The count alone does
// not tell two transactions apart: measured on SQL Server 2025, a statement
// that ran `COMMIT BEGIN TRANSACTION` left @@TRANCOUNT at 1 and moved the
// transaction ID on. CURRENT_TRANSACTION_ID() needs no permission: a login
// holding none read it.
func (Service) TransactionIdentity(ctx context.Context, tx *sql.Tx) (string, error) {
	var identity string
	if err := tx.QueryRowContext(ctx, "SELECT CONCAT(CURRENT_TRANSACTION_ID(), N'/', @@TRANCOUNT)").Scan(&identity); err != nil {
		return "", fmt.Errorf("name the transaction: %w", err)
	}
	return identity, nil
}

// OutsideTransaction asks the server: a session with @@TRANCOUNT zero is
// outside any transaction, whoever opened the last one.
func (Service) OutsideTransaction(ctx context.Context, session *sqlrunner.Conn) bool {
	var open int
	if err := session.QueryRowContext(ctx, "SELECT @@TRANCOUNT").Scan(&open); err != nil {
		return false
	}
	return open == 0
}

// openEntra never falls back to password authentication. The optional
// driver implements driver.DriverContext to validate the DSN before dialing.
func openEntra(dsn string, drivers []string) (*sql.DB, error) {
	const name = "ptah-azuresql"
	if !slices.Contains(drivers, name) {
		return nil, &connector.InvalidURLError{Cause: fmt.Errorf("SQL Server fedauth needs ptah.run/dbschema/azuresql.Register() before connecting")}
	}
	db, err := sql.Open(name, dsn)
	if err != nil {
		return nil, &connector.InvalidURLError{Cause: fmt.Errorf("SQL Server fedauth: %w", err)}
	}
	return db, nil
}
