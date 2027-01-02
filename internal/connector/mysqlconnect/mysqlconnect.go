// Package mysqlconnect connects to the engines that speak the MySQL wire
// protocol, MySQL and MariaDB, through go-sql-driver/mysql. One service serves
// both and reads catalog.ServerInfo.Dialect where they differ.
package mysqlconnect

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cabundle"
	"ptah.run/internal/connector"
	"ptah.run/internal/dbschema/mysql"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/sqlmode"
	"ptah.run/internal/sqlrunner"
)

// Registrations registers the service under MySQL and MariaDB.
func Registrations() []connector.Registration {
	return []connector.Registration{
		{Dialect: platform.MySQL, Service: Service{}},
		{Dialect: platform.MariaDB, Service: Service{}},
	}
}

// Service is the MySQL wire family's connector.
type Service struct {
	connector.Base
}

// errURLNamesNoDatabase refuses a MySQL-family URL that selects no database,
// and says what to write instead.
//
// The pinned community binary reads such a URL as the whole server: it
// inspects every database, plans CREATE DATABASE and DROP DATABASE, keeps its
// revisions in a database of their own, and `schema clean` drops every
// database on the server. dbschema.ConnectToServer opens one for the callers
// that handle a server; every other caller reads and changes one database, so
// it is refused rather than handed a server (stokaro/ptah#3761,
// stokaro/ptah#3789).
var errURLNamesNoDatabase = errors.New(
	"the database URL names no database, and this command reads and changes one MySQL or MariaDB database, " +
		"not a whole server. Name the database in the URL path (mysql://user@host:3306/app) or, " +
		"for a socket URL, in the database parameter (mysql+unix://user@/run/mysqld/mysqld.sock?database=app), " +
		"and run the command once for each database")

// RequireDatabase refuses a URL that names no database: its session would
// start with no default database, so what a caller written for one database
// reads or changes would be decided by nothing the operator wrote.
func (Service) RequireDatabase(parsed *url.URL) error {
	if strings.TrimPrefix(parsed.Path, "/") == "" {
		return errURLNamesNoDatabase
	}
	return nil
}

// Open opens the pool through go-sql-driver/mysql.
//
// The connector reads the CA bundle and client identity before dialing
// the first connection. A file error stops the operation before any SQL.
func (Service) Open(ctx context.Context, request connector.Request) (*connector.Pool, error) {
	db, err := openMySQL(request)
	if err != nil {
		return nil, err
	}
	if err := connector.Ping(ctx, db); err != nil {
		return nil, err
	}
	return &connector.Pool{DB: db}, nil
}

// openMySQL opens the pool without connecting.
//
// The usual URL is opened by the driver the dialect descriptor names,
// from its DSN. A URL with TLS parameters of Ptah's own needs a driver
// configuration that carries the TLS settings as a value. go-sql-driver
// otherwise takes custom TLS settings only by name, from a registry every
// connection in the process shares (mysql.RegisterTLSConfig), where two
// connections with different roots or client identities would race for one
// name and a registered name outlives its connection.
func openMySQL(request connector.Request) (*sql.DB, error) {
	parsed, err := atlasurl.ParseMySQLURL(request.URL)
	if err != nil && !errors.Is(err, atlasurl.ErrNotMySQLURL) {
		return nil, err
	}
	if err != nil || !parsed.OwnsTLS() {
		return connector.OpenDB(request.Dialect.Driver, convertMySQLURL(request.URL))
	}
	config, err := ownTLSConfig(parsed)
	if err != nil {
		return nil, err
	}
	driverConnector, err := mysqldriver.NewConnector(config)
	if err != nil {
		return nil, fmt.Errorf("failed to open database connection: %w", err)
	}
	return sql.OpenDB(driverConnector), nil
}

// ownTLSConfig applies the TLS parameters Ptah owns. It keeps the system roots
// unless the URL names its own authorities. It verifies the host unless the URL
// leaves that out, which the parser allows only beside authorities of its own.
// Load the pair before opening the pool so no connection can start with an
// incomplete identity.
//
// ssl-mode=REQUIRED verifies nothing, and Ptah builds no configuration for it.
// The parser hands it to the driver as tls=skip-verify, and only the client
// certificate is added to the configuration the driver makes of that.
func ownTLSConfig(parsed atlasurl.MySQLURL) (*mysqldriver.Config, error) {
	host, _, _ := parsed.HostPort()
	config := parsed.DriverConfig()
	if parsed.TLS() != atlasurl.MySQLTLSEncrypted {
		config.TLS = &tls.Config{
			ServerName: host,
			MinVersion: tls.VersionTLS12,
		}
	}
	if path := parsed.CAFile(); path != "" {
		roots, err := cabundle.Load(path)
		if err != nil {
			return nil, fmt.Errorf("the ssl-ca parameter names a CA bundle Ptah cannot use: %w", err)
		}
		config.TLS.RootCAs = roots
		if parsed.TLS() == atlasurl.MySQLTLSVerifiedCA {
			cabundle.VerifyAuthorityOnly(config.TLS)
		}
	}
	if cert, key := parsed.ClientCertificate(); cert != "" {
		pair, err := cabundle.LoadClientPair(cert, key)
		if err != nil {
			return nil, fmt.Errorf("cannot load the client certificate and private key named by ssl-cert and ssl-key: %w", err)
		}
		config.TLS.Certificates = []tls.Certificate{pair}
	}
	return config, nil
}

// convertMySQLURL converts a MySQL-family URL into go-sql-driver's DSN.
//
// The DSN is atlasurl.ParseMySQLURL's, which is also where dbschema reads the
// database. One parser is what keeps the two in agreement: with a recognizer
// in each, a URL can reach the driver with its scheme attached, or be rebuilt
// around a host that was never one (stokaro/ptah#1540).
func convertMySQLURL(dbURL string) string {
	mysqlURL, err := atlasurl.ParseMySQLURL(dbURL)
	if err != nil {
		// The connection parsed this URL before reaching here, so a failure
		// is unreachable rather than tolerated. Returning the input leaves the
		// driver to report on it.
		return dbURL
	}
	return mysqlURL.DSN()
}

// Describe reads the version banner, the product it names and the database
// the URL selects, by the name the server gives it.
func (Service) Describe(
	ctx context.Context,
	opened *connector.Pool,
	request connector.Request,
	info catalog.ServerInfo,
) (catalog.ServerInfo, error) {
	var version string
	err := opened.DB.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version)
	if err != nil {
		return info, fmt.Errorf("failed to get MySQL/MariaDB version: %w", err)
	}
	info.Version = version
	info.Dialect = detectMySQLWireDialect(version)
	info.IdentifierSemantics = identifier.ForDialect(info.Dialect)
	// Read on every connection, the whole server included: the setting is the
	// server's, and a comparison reads it wherever a schema file names the
	// selected database in another case.
	var folds bool
	if err := opened.DB.QueryRowContext(ctx, mysqlname.FoldsNamesQuery).Scan(&folds); err != nil {
		return info, fmt.Errorf("failed to read whether the MySQL/MariaDB server folds database names: %w", err)
	}
	info.NameFolding = catalog.NameFoldingExact
	if folds {
		info.NameFolding = catalog.NameFoldingFolds
	}
	// Every session of the pool opens with the URL's charset and collation
	// parameters, so the first one answers for all of them.
	if err := opened.DB.QueryRowContext(ctx, "SELECT @@character_set_connection, @@collation_connection").
		Scan(&info.ConnectionCharacterSet, &info.ConnectionCollation); err != nil {
		return info, fmt.Errorf("failed to read the MySQL/MariaDB connection character set: %w", err)
	}

	// The database the URL names. None is a whole-server connection, which
	// only dbschema.ConnectToServer opens: the session selects no database,
	// and the empty schema is what every realm question reads it by. A
	// borrowed pool has no URL, and a session of it says which database it
	// selected, in the server's spelling; that one read stands for every
	// session of the pool.
	info.Schema = strings.TrimPrefix(request.Parsed.Path, "/")
	if request.Borrowed {
		selected, err := sessionDatabase(ctx, opened)
		if err != nil {
			return info, err
		}
		info.Schema = selected
	}
	info.WholeServer = info.Schema == ""
	if !info.WholeServer {
		selected, err := serverSpelling(ctx, opened, request, info.Schema)
		if err != nil {
			return info, err
		}
		if folds {
			if err := refuseNamesakeDatabase(ctx, opened, info.Schema); err != nil {
				return info, err
			}
		}
		info.Schema = selected
	}
	// A MySQL-family schema is a database, so no static dialect rule can
	// name the one that owns an unqualified table the way "public" and
	// "main" do; only the connection knows it. Leaving the field empty is
	// what made the two comparison sides key differently: the catalog
	// reports every table with no schema, while a desired state written as
	// Atlas HCL carries `schema = schema.<database>`. Measured on live
	// MySQL 9.7.1, `schema apply` fed the database's own inspected HCL
	// planned CREATE TABLE and DROP TABLE for every table where the pinned
	// Atlas community v1.3.0 binary answered "Schema is synced, no changes
	// to be made" (stokaro/ptah#1244). SQL Server pins the same field from
	// the same place.
	info.IdentifierSemantics.DefaultSchema = info.Schema
	return info, nil
}

// serverSpelling is the server's name for the database a connection
// selects: what a session of a borrowed pool answered, which is already the
// server's, and otherwise what the server answers for the one the URL names.
func serverSpelling(ctx context.Context, opened *connector.Pool, request connector.Request, name string) (string, error) {
	if request.Borrowed {
		return name, nil
	}
	return selectedDatabase(ctx, opened)
}

// selectedDatabase is the name the server gives the database the session
// selected. A server started with lower_case_table_names=1 folds the name a
// URL spells: measured on MySQL 8.4.13 and MariaDB 11.8.9, a URL naming R_LC
// selects r_lc, and DATABASE() and every catalog row say r_lc. The schema
// reader reads DATABASE(), so a schema taken from the URL keys the
// description by a name no object carries, and a comparison reports each view
// and grant twice, missing under one name and extra under the other.
func selectedDatabase(ctx context.Context, opened *connector.Pool) (string, error) {
	selected, err := sessionDatabase(ctx, opened)
	if err != nil {
		return "", err
	}
	if selected == "" {
		return "", errors.New("the MySQL/MariaDB session selected no database although the URL names one")
	}
	return selected, nil
}

// sessionDatabase is the database a session of the pool selected, or empty
// when it selected none.
func sessionDatabase(ctx context.Context, opened *connector.Pool) (string, error) {
	var selected sql.NullString
	if err := opened.DB.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&selected); err != nil {
		return "", fmt.Errorf("failed to read the selected MySQL/MariaDB database: %w", err)
	}
	return selected.String, nil
}

// refuseNamesakeDatabase refuses a connection to the database written, on a
// server that folds names, where the server holds that database beside a
// namesake ([mysqlname.FoldedNamesakeError]). The session reaches the lowered
// name whichever spelling the URL wrote, so every verb on the connection
// describes and changes that database: measured on MariaDB 12.3.3 restarted
// with lower_case_table_names=1 over NM2 and nm2, an apply on a URL naming NM2
// for a file declaring keep alone dropped nm2.other, `migrations generate`
// wrote `DROP TABLE other;`, and `db drop-all` and `ptah-compat schema clean`
// listed the tables of nm2. The read behind each of them also described the
// primary key of keep as (id, id), merging the rows information_schema answers
// for both directories. A whole-server connection selects no database, and its
// read refuses the namesakes it covers.
func refuseNamesakeDatabase(ctx context.Context, opened *connector.Pool, written string) error {
	rows, err := opened.DB.QueryContext(ctx, mysqlname.NamesakeDatabasesQuery())
	if err != nil {
		return fmt.Errorf("failed to list the MySQL/MariaDB databases that share the selected database's name: %w", err)
	}
	defer rows.Close()
	var held []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return fmt.Errorf("failed to list the MySQL/MariaDB databases that share the selected database's name: %w", err)
		}
		held = append(held, name)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to list the MySQL/MariaDB databases that share the selected database's name: %w", err)
	}
	if len(held) > 1 {
		return &mysqlname.FoldedNamesakeError{URLDatabase: written, Names: held}
	}
	return nil
}

// detectMySQLWireDialect names the product behind a MySQL-wire connection from its
// VERSION() banner, reading the table the PostgreSQL wire's detection reads.
//
// Unlike the PostgreSQL wire, the server is the whole answer here and the
// scheme the operator connected with is not consulted. MariaDB announces itself
// in every banner, the replication prefix included, and a banner without it is
// a MySQL server. `mysql://`, `mariadb://` and `maria://` open one driver, so
// the scheme cannot say which of the two a server is; the pinned community
// binary decides by the server the same way, and printed byte-identical
// `schema inspect` output through all three against MariaDB 11.8.9 and against
// MySQL 8.4.11. Read from the scheme, a `mariadb://` URL naming a MySQL server
// plans MariaDB statements for it, and a dev URL spelled differently from its
// target is refused as another dialect on the same server (stokaro/ptah#3756).
func detectMySQLWireDialect(version string) string {
	if capability.BannerPlatform(version) == platform.MariaDB {
		return platform.MariaDB
	}
	return platform.MySQL
}

// NewReader returns the MySQL-family reader. The set decides which spelling of
// the CHECK_CONSTRAINTS read is asked first. MySQL's view has no TABLE_NAME --
// that column is a MariaDB extension -- so without this every MySQL schema
// read spent a round trip being told error 1054 (stokaro/ptah#916).
func (Service) NewReader(_ *connector.Pool, info catalog.ServerInfo, runner sqlrunner.Runner) catalog.SchemaReader {
	reader := mysql.NewMySQLReaderWithCapabilities(runner, info.Capabilities)
	reader.SetNameFolding(info.NameFolding)
	return reader
}

// NewWriter returns the MySQL-family writer, bound to the pinned session when
// there is one.
func (Service) NewWriter(
	opened *connector.Pool,
	info catalog.ServerInfo,
	runner sqlrunner.Runner,
	session *sql.Conn,
) catalog.SchemaWriter {
	if session != nil {
		return mysql.NewMySQLWriterForPinnedRunner(runner, opened.DB, session, info.Schema, info.Dialect, info.Version)
	}
	return mysql.NewMySQLWriterForRunner(runner, opened.DB, info.Schema, info.Dialect, info.Version)
}

// Refine reads the sql_mode a session of the connection starts with, which
// decides how the server reads a backslash in a string literal, and the
// server's binary-log settings, which decide the data access a function can
// be created with.
func (Service) Refine(
	ctx context.Context,
	opened *connector.Pool,
	_ connector.Request,
	info catalog.ServerInfo,
	caps capability.Capabilities,
) (capability.Capabilities, error) {
	refined, err := refineSQLModeCapabilities(caps, func(destination ...any) error {
		return opened.DB.QueryRowContext(ctx, "SELECT @@SESSION.sql_mode").Scan(destination...)
	})
	if err != nil {
		return capability.Capabilities{}, err
	}
	if capability.CompatibleServer(platform.MySQL, info.Version) == "TiDB" {
		refined, err = refineTiDBChecks(refined, func(destination ...any) error {
			return opened.DB.QueryRowContext(ctx, "SELECT @@GLOBAL.tidb_enable_check_constraint").Scan(destination...)
		})
		if err != nil {
			return capability.Capabilities{}, err
		}
	}
	return refineFunctionDataAccess(refined, func(destination ...any) error {
		return opened.DB.QueryRowContext(ctx, functionDataAccessQuery).Scan(destination...)
	}), nil
}

// ServesReadOnlyTransactions reports whether the server takes START TRANSACTION
// READ ONLY. TiDB 7.5.8 and 8.5.8 answer Error 1235, so a query that asked for
// one runs in an ordinary transaction there, which is rolled back.
func (Service) ServesReadOnlyTransactions(info catalog.ServerInfo) bool {
	return capability.CompatibleServer(platform.MySQL, info.Version) != "TiDB"
}

// refineTiDBChecks gives a TiDB server the CHECK capabilities where
// tidb_enable_check_constraint, the global variable scan reads, is on. TiDB then
// stores and enforces a CHECK, and while the variable is off, its default, it
// drops the clause with a warning.
func refineTiDBChecks(caps capability.Capabilities, scan func(...any) error) (capability.Capabilities, error) {
	var enabled int64
	if err := scan(&enabled); err != nil {
		return capability.Capabilities{}, fmt.Errorf("query tidb_enable_check_constraint: %w", err)
	}
	return caps.With(capability.CheckConstraintsEnforced, enabled != 0).
		With(capability.DropCheckClause, enabled != 0).
		With(capability.NotEnforcedChecks, enabled != 0), nil
}

// RefineSession reads the foreign-key reference policy and the sql_mode of
// the pinned session, both of which MySQL lets a session change, and the
// server's binary-log settings again, since a global variable may have
// changed since the connection opened.
func (Service) RefineSession(
	ctx context.Context,
	session *sql.Conn,
	info catalog.ServerInfo,
	caps, baseline capability.Capabilities,
) (capability.Capabilities, error) {
	refined, err := refineMySQLForeignKeyCapabilities(info.Dialect, caps, baseline, func(destination ...any) error {
		return session.QueryRowContext(ctx, "SELECT @@SESSION.restrict_fk_on_non_standard_key").Scan(destination...)
	})
	if err != nil {
		return capability.Capabilities{}, err
	}
	refined, err = refineSQLModeCapabilities(refined, func(destination ...any) error {
		return session.QueryRowContext(ctx, "SELECT @@SESSION.sql_mode").Scan(destination...)
	})
	if err != nil {
		return capability.Capabilities{}, err
	}
	return refineFunctionDataAccess(refined, func(destination ...any) error {
		return session.QueryRowContext(ctx, functionDataAccessQuery).Scan(destination...)
	}), nil
}

// functionDataAccessQuery reads the two server settings that decide whether
// CREATE FUNCTION refuses a NOT DETERMINISTIC function with CONTAINS SQL or
// MODIFIES SQL DATA with Error 1418.
const functionDataAccessQuery = "SELECT @@GLOBAL.log_bin, @@GLOBAL.log_bin_trust_function_creators"

// refineFunctionDataAccess sets [capability.UncheckedFunctionDataAccess] to
// whether the settings scan reads let the server accept every data access of
// a NOT DETERMINISTIC function: binary logging is off, or
// log_bin_trust_function_creators is on. Measured on MySQL 26.10 and MariaDB
// 12.3, with binary logging on and the variable off, CREATE FUNCTION refuses
// NOT DETERMINISTIC CONTAINS SQL and NOT DETERMINISTIC MODIFIES SQL DATA with
// Error 1418, for an account with SUPER too.
//
// A failed read leaves the key off rather than failing the connection: the
// renderer then writes such a function as READS SQL DATA, which every server
// accepts, and says so in the plan.
func refineFunctionDataAccess(caps capability.Capabilities, scan func(...any) error) capability.Capabilities {
	var logBin, trusted sql.NullInt64
	if err := scan(&logBin, &trusted); err != nil || !logBin.Valid || !trusted.Valid {
		return caps.With(capability.UncheckedFunctionDataAccess, false)
	}
	return caps.With(capability.UncheckedFunctionDataAccess, logBin.Int64 == 0 || trusted.Int64 != 0)
}

// refineSQLModeCapabilities sets [capability.NoBackslashEscapes] to whether
// the sql_mode scan reads names NO_BACKSLASH_ESCAPES. A session in that mode
// reads a backslash in a string literal as the character, so a literal
// rendered for it keeps each backslash single. A failed read
// fails the refinement: a guess would store the wrong characters on one of
// the two kinds of session.
func refineSQLModeCapabilities(caps capability.Capabilities, scan func(...any) error) (capability.Capabilities, error) {
	var sqlMode string
	if err := scan(&sqlMode); err != nil {
		return capability.Capabilities{}, fmt.Errorf("query sql_mode: %w", err)
	}
	return caps.With(capability.NoBackslashEscapes, sqlmode.Has(sqlMode, sqlmode.NoBackslashEscapes)), nil
}

// refineMySQLForeignKeyCapabilities decides, on a MySQL release line that requires
// a unique foreign-key reference, which reference policy the session runs:
// restrict_fk_on_non_standard_key off relaxes it to an indexed reference.
// scan reads the variable; it is not asked on MariaDB or on a line without the
// requirement.
func refineMySQLForeignKeyCapabilities(
	dialect string,
	caps,
	baseline capability.Capabilities,
	scan func(...any) error,
) (capability.Capabilities, error) {
	if platform.NormalizeDialect(dialect) != platform.MySQL ||
		!baseline.Has(capability.ForeignKeysRequireUniqueReference) {
		return caps, nil
	}

	var restrictNonstandardKey int64
	if err := scan(&restrictNonstandardKey); err != nil {
		return capability.Capabilities{}, fmt.Errorf("query restrict_fk_on_non_standard_key: %w", err)
	}
	if restrictNonstandardKey != 0 {
		return caps.
			With(capability.ForeignKeysRequireIndexedReference, false).
			With(capability.ForeignKeysRequireUniqueReference, true), nil
	}

	return caps.
		With(capability.ForeignKeysRequireUniqueReference, false).
		With(capability.ForeignKeysRequireIndexedReference, true), nil
}

// ResolveIdentifierSemantics asks the server which index names collide, and
// answers column names by the same classes, since the server compares both by
// one rule. The MySQL family is the second dialect whose index-name
// equivalence the server is the only authority on, and it is asked a
// different question: SQL Server can partition a set under a collation, while
// neither MySQL nor MariaDB exposes the fold its identifier comparison uses,
// so what is asked is the collision itself (stokaro/ptah#2768,
// stokaro/ptah#6856).
func (Service) ResolveIdentifierSemantics(
	ctx context.Context,
	executor connector.Executor,
	info catalog.ServerInfo,
	names []string,
) (identifier.Semantics, error) {
	return resolveIndexNames(ctx, executor, info, names)
}
