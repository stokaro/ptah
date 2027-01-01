// Package sqliteconnect connects to SQLite: a local file or an in-memory
// database through modernc's driver, or a remote libSQL (Turso) server, which
// keeps SQLite's schema semantics over its own transport. The URL chooses the
// transport; the dialect is SQLite's either way.
package sqliteconnect

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strings"

	_ "github.com/tursodatabase/libsql-client-go/libsql" // registers the libsql driver a libsql:// URL opens

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/connector"
	"ptah.run/internal/dbschema/sqlite"
	sqliteurl "ptah.run/internal/dburlext/sqlite"
	"ptah.run/internal/sqlrunner"
)

// Registrations registers the service under SQLite.
func Registrations() []connector.Registration {
	return []connector.Registration{{Dialect: platform.SQLite, Service: Service{}}}
}

// Service is SQLite's connector.
type Service struct {
	connector.Base
}

// HoldsBytes keeps values the driver scans as bytes. Both SQLite drivers
// return a string for TEXT and []byte for BLOB, regardless of column type.
func (Service) HoldsBytes(string) bool { return true }

// libSQLDriver is the database/sql name the libsql driver registers.
const libSQLDriver = "libsql"

// Adopt accepts a pool opened through the dialect's own driver or through the
// libsql driver. A local pool whose main database has no file, an in-memory or
// a temporary one, is reported as one session, as Open reports it: each
// connection holds a database of its own there, so a session Ptah pinned is
// returned to the pool rather than discarded with the database in it.
func (Service) Adopt(ctx context.Context, db *sql.DB, request connector.Request) (*connector.Pool, error) {
	pool, err := connector.AdoptPool(ctx, db, request.Dialect.Name, request.Dialect.Driver, libSQLDriver)
	if err != nil {
		return nil, err
	}
	if connector.RequireDriver(db, request.Dialect.Name, libSQLDriver) == nil {
		return pool, nil
	}
	var file string
	if err := db.QueryRowContext(ctx, "SELECT file FROM pragma_database_list WHERE name = 'main'").Scan(&file); err != nil {
		return nil, fmt.Errorf("failed to read where the SQLite main database is stored: %w", err)
	}
	pool.SingleSession = file == ""
	return pool, nil
}

// Open opens a URL that names a libSQL server on the libsql driver and every
// other SQLite URL, libsql+file:// among them, on the dialect's own. An in-memory database has no
// existence apart from its connection, so its pool keeps one: every caller
// shares that session, and closing it discards the database.
func (Service) Open(ctx context.Context, request connector.Request) (*connector.Pool, error) {
	driverName, dataSourceName, remote := libSQLDriverConfig(request.URL)
	if !remote {
		driverName, dataSourceName = request.Dialect.Driver, convertSQLiteURL(request.URL)
		if err := refuseRepeatedMode(dataSourceName); err != nil {
			return nil, err
		}
	}
	db, err := connector.OpenDB(driverName, dataSourceName)
	if err != nil {
		return nil, err
	}
	singleSession := !remote && isSQLiteMemoryDSN(dataSourceName)
	if singleSession {
		db.SetMaxOpenConns(1)
	}
	if err := connector.Ping(ctx, db); err != nil {
		return nil, err
	}
	pool := &connector.Pool{DB: db, SingleSession: singleSession}
	if remote {
		pool.BenignClose = libSQLTeardownIsBenign
	}
	return pool, nil
}

// libSQLDriverConfig maps the libsql spellings that name a server onto the
// transport the community binary uses for each:
//
//	libsql://host      -> POST https://host/v2/pipeline
//	libsql+ws://host   -> a WebSocket dial
//	libsql+wss://host  -> a WebSocket dial over TLS
//
// The client library spells the last two `ws://` and `wss://`, and takes
// `libsql://` as it is. Anything else names no server and is left to the local
// SQLite driver.
func libSQLDriverConfig(dbURL string) (driverName, dataSourceName string, remote bool) {
	scheme, rest, found := strings.Cut(dbURL, "://")
	if !found {
		return "", "", false
	}
	switch strings.ToLower(scheme) {
	case "libsql":
		return libSQLDriver, dbURL, true
	case "libsql+ws":
		return libSQLDriver, "ws://" + rest, true
	case "libsql+wss":
		return libSQLDriver, "wss://" + rest, true
	}
	return "", "", false
}

// libSQLTeardownIsBenign reports the one close error the libsql WebSocket
// transport always produces and which is not a failure.
//
// Measured against libsql-server v0.24.32: EVERY libsql WebSocket connection
// that ran a statement reports `failed to close WebSocket: failed to read frame
// header: EOF` on Close, and one that ran none closes cleanly. The server hangs
// up first, so the client's read of the close frame returns io.EOF. Reporting
// it would put a warning on stderr after every successful command, which the
// pinned community binary does not, and which would be the only difference
// between the two on this transport (stokaro/ptah#1615).
//
// Only io.EOF is swallowed, and only on this transport: a genuine close
// failure still reaches the caller.
func libSQLTeardownIsBenign(err error) bool {
	return errors.Is(err, io.EOF)
}

func convertSQLiteURL(dbURL string) string {
	// Through connector.ParseURL rather than url.Parse: a Windows absolute
	// path is refused by the latter, and returning the URL whole then handed
	// the driver a string beginning with sqlite:// as though it were a
	// filename.
	parsed, err := connector.ParseURL(dbURL)
	if err != nil {
		return dbURL
	}
	if parsed.Scheme == "" {
		return dbURL
	}

	var dsn string
	switch {
	case parsed.Opaque != "":
		dsn = parsed.Opaque
	case parsed.Host != "" && parsed.Path != "":
		dsn = parsed.Host + parsed.Path
	case parsed.Host != "":
		dsn = parsed.Host
	case parsed.Path == "/:memory:":
		dsn = ":memory:"
	case parsed.Path != "":
		dsn = parsed.Path
	default:
		dsn = ":memory:"
	}

	query := parsed.Query()
	if !hasSQLiteForeignKeysPragma(query) {
		query.Add("_pragma", "foreign_keys(1)")
	}
	if !hasBusyTimeout(query) {
		query.Add("_pragma", "busy_timeout(5000)")
	}
	dsn = sqliteURI(dsn, parsed, query)
	if encoded := query.Encode(); encoded != "" {
		dsn += "?" + encoded
	}
	return dsn
}

// sqliteURI keeps plain paths for driver-only options. SQLite itself sees
// URI options only on file: names. Escape the decoded path exactly once so
// a percent sign or a query delimiter cannot select a different database.
func sqliteURI(dsn string, parsed *url.URL, query url.Values) string {
	if strings.HasPrefix(dsn, "file:") || dsn == ":memory:" {
		return dsn
	}
	// An opaque name retains the URL escapes that a parsed path has
	// already lost. SQLite decodes them when it opens a named memory URI.
	if parsed.Opaque != "" && query.Get("mode") == "memory" {
		return "file:" + dsn
	}
	if slices.ContainsFunc([]string{"mode", "cache", "immutable", "nolock", "psow", "vfs", "modeof"}, query.Has) {
		return "file:" + (&url.URL{Path: dsn}).EscapedPath()
	}
	return dsn
}

func refuseRepeatedMode(dsn string) error {
	_, rawQuery, _ := strings.Cut(dsn, "?")
	query, err := url.ParseQuery(rawQuery)
	if err != nil {
		return nil
	}
	return sqliteurl.RefuseRepeatedMode(query)
}

// isSQLiteMemoryDSN reports whether dsn opens a database that lives in one
// connection: `:memory:`, a URI that says mode=memory, or a `file:` URI with no
// name, which SQLite opens as a private temporary database for each
// connection.
func isSQLiteMemoryDSN(dsn string) bool {
	path, rawQuery, _ := strings.Cut(dsn, "?")
	if path == "" || path == ":memory:" || path == "file:" {
		return true
	}
	if strings.EqualFold(path, "file::memory:") {
		return true
	}
	query, err := url.ParseQuery(rawQuery)
	if err != nil {
		return false
	}
	return strings.EqualFold(query.Get("mode"), "memory")
}

func hasSQLiteForeignKeysPragma(query url.Values) bool {
	for _, pragma := range query["_pragma"] {
		if strings.Contains(strings.ToLower(pragma), "foreign_keys") {
			return true
		}
	}
	return false
}

// Describe reads the SQLite version. A SQLite connection has one schema,
// main.
func (Service) Describe(
	ctx context.Context,
	opened *connector.Pool,
	_ connector.Request,
	info catalog.ServerInfo,
) (catalog.ServerInfo, error) {
	var version string
	if err := opened.DB.QueryRowContext(ctx, "SELECT sqlite_version()").Scan(&version); err != nil {
		return info, fmt.Errorf("failed to get SQLite version: %w", err)
	}
	info.Version = version
	info.Schema = "main"
	// Already what the dialect rule answers. Assigned anyway so the rule is
	// one line in every engine: four of the six pinned it and two did not,
	// and the two that did not were the defect.
	info.IdentifierSemantics.DefaultSchema = info.Schema
	return info, nil
}

// NewReader returns the SQLite reader. libsql reaches a remote server, but the
// schema it serves is SQLite's, so it takes SQLite's reader, writer and
// executor unchanged.
func (Service) NewReader(_ *connector.Pool, info catalog.ServerInfo, runner sqlrunner.Runner) catalog.SchemaReader {
	return sqlite.NewSQLiteReader(runner, info.Schema)
}

// NewWriter returns the SQLite writer, bound to the pinned session when there
// is one.
func (Service) NewWriter(_ *connector.Pool, info catalog.ServerInfo, runner sqlrunner.Runner, session *sql.Conn) catalog.SchemaWriter {
	if session != nil {
		return sqlite.NewSQLiteWriterForPinnedRunner(runner, session, info.Schema)
	}
	return sqlite.NewSQLiteWriterForRunner(runner, info.Schema)
}

// RestrictUntrustedSQL makes the engine refuse ATTACH, DETACH and VACUUM INTO
// and the loading of native extensions on the session, and verifies the
// restriction is in force.
func (Service) RestrictUntrustedSQL(ctx context.Context, session *sql.Conn) error {
	return sqlite.RestrictSession(ctx, session)
}

// RollbackOperatorTransaction also protects an in-memory database, whose
// only session cannot be discarded without losing the database.
func (Service) RollbackOperatorTransaction(ctx context.Context, session connector.OperatorSession) (bool, error) {
	_, err := session.ExecContext(ctx, "ROLLBACK")
	if err != nil && strings.Contains(err.Error(), "no transaction is active") {
		return false, nil
	}
	return err == nil, err
}

// PrepareReadOnly preserves query_only on a connection that may be returned
// to an in-memory database's pool. SQLite's BEGIN alone permits writes.
func (Service) PrepareReadOnly(ctx context.Context, session *sql.Conn) (func(context.Context) error, error) {
	var current int
	if err := session.QueryRowContext(ctx, "PRAGMA query_only").Scan(&current); err != nil {
		return nil, err
	}
	if current != 0 {
		return nil, nil
	}
	if _, err := session.ExecContext(ctx, "PRAGMA query_only=ON"); err != nil {
		return nil, err
	}
	return func(cleanup context.Context) error {
		_, err := session.ExecContext(cleanup, "PRAGMA query_only=OFF")
		return err
	}, nil
}

// hasBusyTimeout preserves an explicit zero, which asks SQLite to return
// immediately. The local driver also accepts both shorthand parameters.
func hasBusyTimeout(query url.Values) bool {
	if query.Has("_busy_timeout") || query.Has("_timeout") {
		return true
	}
	for _, pragma := range query["_pragma"] {
		key, _, _ := strings.Cut(pragma, "(")
		key, _, _ = strings.Cut(key, "=")
		if _, suffix, ok := strings.Cut(key, "."); ok {
			key = suffix
		}
		if strings.EqualFold(strings.Trim(strings.TrimSpace(key), "\"'\x60[]"), "busy_timeout") {
			return true
		}
	}
	return false
}
