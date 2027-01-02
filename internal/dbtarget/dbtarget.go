// Package dbtarget resolves the address of a live database for an integration
// test, from one declaration of which environment variable names an engine.
//
// It exists because the alternative was measured and is worse. Before this
// package, 129 test files each decided for themselves where to look, and the
// names drifted: PostgreSQL answered to POSTGRES_TEST_DSN, POSTGRES_URL and
// TEST_DATABASE_URL, MySQL to four spellings, and one CI step set 34 variables
// so that whichever a test happened to read would be present. A test written
// against a name that step did not set would skip in silence, and a skip reads
// as a pass, so the run stayed green while covering less than it claimed.
//
// The rule this package makes enforceable is that a test asks for an engine
// and never for a variable. A new test cannot invent a spelling, because there
// is nowhere to invent one; adding an engine or a synonym is an edit here.
package dbtarget

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"ptah.run/internal/atlasurl"
)

// Engine names a database an integration test can ask for.
type Engine int

// The engines the repository has live coverage for.
//
// MySQLAdmin is not MySQL under another name: it is the same server reached
// with an account that may create and drop databases, which the tests that
// exercise provisioning need and the rest must not have.
const (
	PostgreSQL Engine = iota
	MySQL
	MySQLAdmin
	// PostgreSQLPooled is the same PostgreSQL server reached through a
	// transaction-pooling proxy rather than directly.
	//
	// It is its own engine because what it is for is the difference. A
	// transaction pooler hands a client whichever backend is free between
	// transactions, so anything Ptah keeps in a session -- a search_path, a
	// session advisory lock -- belongs to a backend the next statement may not
	// get. Pointing that test at POSTGRES_TEST_DSN would leave it measuring a
	// direct connection and reporting the proxy as covered
	// (stokaro/ptah#1029).
	PostgreSQLPooled
	// TimescaleDB is a PostgreSQL server with the TimescaleDB extension
	// installed.
	//
	// It is its own engine for the reason PostgreSQLPooled is: what it is for
	// is the difference. TimescaleDB puts no token in `version()` -- measured
	// on 2.29.2, `SELECT version()` answers
	// `PostgreSQL 17.11 on x86_64-pc-linux-musl` -- so the only evidence is
	// pg_extension, and a test pointed at POSTGRES_TEST_DSN would find no
	// extension, describe nothing, and report the hypertable path as covered
	// (stokaro/ptah#1026).
	TimescaleDB
	MariaDB
	MariaDBAdmin
	ClickHouse
	SQLServer
	CockroachDB
	YugabyteDB
	// Oracle is a live Oracle server on a line Ptah declares, reached with an
	// ordinary schema owner. The shards of the integration contour point it at
	// Oracle 23 (stokaro/ptah#1875), and the Oracle 19c leg points it at 19c
	// (stokaro/ptah#6609), so a test asking for it runs on both. A test that
	// needs a construct 19c lacks asks for Oracle23 instead.
	Oracle
	// OracleDev is a second account on such a server, used as a DEV database
	// and never as the target.
	//
	// It exists because Oracle stores a rewrite of a generated column's
	// expression rather than the text it was given, so the declaration has to
	// be put through a server to be comparable -- and that probe creates a
	// permanent table, since Oracle commits its own DDL and refuses a virtual
	// column on a temporary table (ORA-54010). Writing it into the schema under
	// comparison is what this second address exists to avoid
	// (stokaro/ptah#1915).
	OracleDev
	// OracleAdmin is not Oracle under another name, for the same reason
	// MySQLAdmin is not MySQL: it is the same server reached with an account
	// that may CREATE USER and CREATE ROLE, which the tests covering the role
	// catalog need and the rest must not have. The ordinary account is the one
	// every other Oracle test uses, and it must stay ordinary -- the contour's
	// Oracle test calls DropAllTables, which drops every object the connected
	// account owns (stokaro/ptah#1920).
	OracleAdmin
	// MySQLSocket is the MySQL server reached through its Unix socket with a
	// `mysql+unix` URL naming no database, and MariaDBSocket is the MariaDB
	// server reached the same way.
	//
	// They are engines of their own because the transport is what they are
	// for: in a socket URL the path is the socket and the database is a query
	// parameter, so a test pointed at the TCP address would report the socket
	// form as covered while every reader took the database from the path
	// (stokaro/ptah#3755). The account may create databases; a test creates
	// them through the TCP administrative engine and names one with the
	// `database` parameter.
	MySQLSocket
	MariaDBSocket
	// PostgreSQLAliased is a database of its own on the PostgreSQL test server,
	// and PostgreSQLAlias is the same database reached through the pooler
	// under another name.
	//
	// They are engines of their own because the alias is what they are for:
	// two URLs that name different databases and reach one. No comparison of
	// the URLs can see that, only the server's answer about which database a
	// session selected can, and a test proving a dev database is refused
	// before it is reset needs a pair only that answer catches
	// (stokaro/ptah#3769). The database is not ptah_test, so a regression
	// empties it rather than the database every other test shares.
	PostgreSQLAliased
	PostgreSQLAlias
	// MySQLDevServer is a second MySQL server, and MariaDBDevServer a second
	// MariaDB server, each reached with an account that may create and drop
	// databases and through a URL naming none.
	//
	// They are engines of their own because a second server is what they are
	// for. A dev server that is the server a run reads is refused before it is
	// reset, compared by server identity, and a whole server reached through
	// another account or another spelling of the address is the same server.
	// So a run that reads one server and rehearses on another cannot be
	// covered by the servers the other engines name (stokaro/ptah#3885).
	MySQLDevServer
	MariaDBDevServer
	// MariaDB118 is a MariaDB 11.8 server, reached with an account that may
	// create and drop databases.
	//
	// It is an engine of its own because the release line is what it is for.
	// MariaDB 10.11, 11.4 and 11.8 refuse a foreign key dropped and added
	// under one name in one ALTER TABLE with errno 121, and the 12.3 server
	// MariaDB names accepts the statement. A statement shape that merges the
	// pair passes against MariaDB and fails against this server.
	MariaDB118
	// TiDB is a TiDB server, which speaks the mysql dialect with fewer
	// catalogs, reached with an account that may create and drop databases and
	// set global variables.
	TiDB
	// PostgreSQL16 is a PostgreSQL 16 server, reached with an account that
	// may create and drop databases.
	//
	// It is an engine of its own because the release line is what it is for.
	// PostgreSQL 16 has no ALTER COLUMN SET EXPRESSION, which arrived in 17,
	// so a changed generated column takes another path there than on the 18
	// server PostgreSQL names. A plan that reports a change nobody made shows
	// as a statement on 18 and as a manual-migration warning on 16. It also
	// accepts standard_conforming_strings off, which PostgreSQL 19 refuses
	// with SQLSTATE 0A000, so a test that turns the setting off runs here.
	PostgreSQL16
	// PostgreSQL13 is a PostgreSQL 13 server, reached with an account that
	// may create roles and databases.
	//
	// It is an engine of its own because the release line is what it is for.
	// PostgreSQL 16 gave each role membership INHERIT and SET options, and
	// before it a membership holds the admin option only, withdrawn with
	// REVOKE ADMIN OPTION FOR. A plan that is right on 16 and 18 is wrong here
	// if it names an option the older server calls a syntax error.
	PostgreSQL13
	// MySQLFoldedServer is a MySQL server started with
	// --lower-case-table-names=1, and MariaDBFoldedServer a MariaDB server
	// started the same way, each reached with an account that may create and
	// drop databases and through a URL naming none.
	//
	// They are engines of their own because the setting is what they are
	// for. Such a server folds the database name a URL spells, so a URL
	// naming R_LC selects r_lc, and a run that keys its description by the
	// URL's spelling compares objects under a name none of them carries. A
	// server takes the setting only when its data directory is created, so no
	// other server the suite starts can serve these tests.
	MySQLFoldedServer
	MariaDBFoldedServer
	// MySQL84FoldedServer is a MySQL 8.4 server, and MariaDB118FoldedServer a
	// MariaDB 11.8 server, each started with --lower-case-table-names=1 and
	// reached as MySQLFoldedServer is.
	//
	// They are engines of their own because the release line is what they are
	// for, beside the setting. A selection matches the names it meets as the
	// server holds them, and the four lines each read their own catalog for
	// it, so a test that a selection keeps both spellings of a database runs
	// on each line a cell certifies (stokaro/ptah#6785).
	MySQL84FoldedServer
	MariaDB118FoldedServer
	// MariaDBRefoldedServer is a MariaDB server whose lower_case_table_names
	// was raised from 0 to 1 after the database PTAH_REFOLD and the table T
	// of ptah_refold_t were created, reached as MySQLFoldedServer is.
	//
	// It is an engine of its own because the names it holds are what it is
	// for. A server that folds names creates no second name its fold reads
	// as the first, so only a data directory written under another setting
	// holds PTAH_REFOLD beside a ptah_refold, and the server then reaches
	// ptah_refold by either spelling. MySQL refuses to start on such a data
	// directory, and MariaDB starts.
	MariaDBRefoldedServer
	// ClickHouse2410 is the ClickHouse 24.10 server, the oldest release line
	// Ptah certifies, reached with an account that may create and drop
	// databases.
	//
	// It is an engine of its own because the release line is what it is for.
	// Its ALTER TABLE parser rejects a trailing NULL in an added column's type
	// that CREATE TABLE accepts, it has no CHECK GRANT, and it parses a float
	// in an INSERT one unit in the last place away from the literal the newer
	// lines store. A test pointed at ClickHouse alone leaves each of those
	// untested.
	ClickHouse2410
	// PostgreSQLRefusingPool is the PostgreSQL server reached through a
	// transaction-pooling proxy that refuses the search_path startup
	// parameter, which PgBouncer 1.25 does.
	//
	// It is an engine of its own because the refusal is what it is for.
	// PgBouncer 1.26 tracks search_path and applies it, so PostgreSQLPooled
	// never refuses it, and a test of the reconnect Ptah makes without the
	// parameter passes there without reaching it (stokaro/ptah#6893).
	PostgreSQLRefusingPool
	// MySQLCleanup is a MySQL database whose tables a test drops wholesale,
	// reached with an account allowed to drop them.
	//
	// It is not MySQLAdmin: that is an account for provisioning, and this is a
	// database a test empties. A test asks for it by name, so no test that
	// asks for MySQL reaches it.
	MySQLCleanup
	// PostgreSQLRealmDev is a PostgreSQL dev database with no search_path,
	// which the pinned Atlas binary in the reference tests materializes a
	// document declaring more than one schema in.
	//
	// It is not the reference's other dev database: that one is scoped to
	// public on purpose, and the binary refuses a two-schema document put to it
	// with `cannot use HCL with more than 1 schema when dev-url is limited to
	// schema "public"`, a verdict about the dev URL rather than the document.
	// Measured: the binary cleans the realm dev database after each read, so
	// one address answers three two-schema reads and a one-schema read in a
	// row, each at exit 0, and leaves only public behind.
	PostgreSQLRealmDev
	// MySQLPartialRevokesServer is a MySQL server started with
	// --partial-revokes=ON, reached with an account that may create and drop
	// databases and through a URL naming none.
	//
	// It is an engine of its own because the setting is what it is for. Under
	// partial_revokes a database grant reads "%" and "_" as the characters
	// themselves, so GRANT SELECT ON `ab%`.* names a database called ab% and
	// reaches no other. The setting is global, and turning it on in a test
	// changes how every grant on the shared server reads for every test that
	// runs beside it; a server started with it holds no such state for
	// anyone else.
	MySQLPartialRevokesServer
	// MySQLGTIDServer is a MySQL server that enforces GTID consistency
	// (enforce_gtid_consistency = ON), reached with an account that may create
	// and drop databases.
	//
	// It is an engine of its own because the setting is what it is for. Such a
	// server refuses a statement that writes a transactional and a
	// non-transactional table at once (Error 1785), so emptying a database that
	// holds MyISAM and InnoDB tables takes a path no other server exercises.
	// Stock MySQL 8.4 leaves the setting off, so a test pointed at
	// MySQLAdmin there measures nothing.
	MySQLGTIDServer
	// Oracle23 is an Oracle 23 server reached with the ordinary schema owner,
	// the account Oracle names.
	//
	// It is an engine of its own because the line is what it is for. A test
	// asking for it needs a construct Oracle 19c lacks, such as CREATE DOMAIN,
	// the VECTOR type or the BOOLEAN type, so the Oracle 19c leg of the
	// contour, which offers only the Oracle engines above, does not select it
	// and the shards run it against 23.
	Oracle23
	// OracleAdmin23 is the administrative account on an Oracle 23 server, for
	// the same reason as Oracle23: a test asking for it needs a privilege or a
	// feature Oracle 19c lacks, such as CREATE MLE.
	OracleAdmin23
	// ClickHouseKeeper is a ClickHouse server with an embedded Keeper, the
	// shard and replica macros, and an account whose profile sets
	// database_replicated_allow_only_replicated_engine, reached with an
	// account that may create and drop databases.
	//
	// It is an engine of its own because Keeper is what it is for. A
	// Replicated database and a table of a Replicated MergeTree engine need
	// it, and a server without one refuses both, so a test of a migration
	// directory written for a replicated cluster reaches nothing on
	// ClickHouse. The profile setting makes a Replicated database refuse a
	// table of any other engine family, as a managed cluster does.
	ClickHouseKeeper
	// ClickHouseDropLimit is a ClickHouse 26.12 server whose configuration
	// sets max_table_size_to_drop and max_partition_size_to_drop to 1 byte,
	// reached with an account that may create and drop databases.
	//
	// It is an engine of its own because the server's configuration is what
	// it is for. A limit in the URL or in a settings profile reaches only the
	// session that sets it, and a test sets those on any server. A limit in
	// the configuration reaches every session on the server: set on a shared
	// server it refuses the drop of every table holding a row, the drops a
	// test runs to clean up after itself included, and no statement of a
	// session can set it.
	//
	// The same configuration turns on implicit_default_workload, another
	// setting no session can change, so the server holds a workload named
	// default that nobody declared.
	ClickHouseDropLimit
	// ClickHouse2410DropLimit is ClickHouseDropLimit on a ClickHouse 24.10
	// server, the oldest release line Ptah certifies. It is an engine of its
	// own for the reason ClickHouseDropLimit is, and because 24.10 drops the
	// storage table of a materialized view under the server's limit when DROP
	// VIEW drops it, whatever the statement's settings say, where 26.11 lifts
	// it.
	ClickHouse2410DropLimit
	// CockroachDB25 is a CockroachDB 25.4 server, reached with an account
	// that may create and drop databases.
	//
	// It is an engine of its own because the release line is what it is for.
	// The 25.4 line has no pg_get_triggerdef, so a read reports every trigger
	// without its WHEN condition, and a test pointed at CockroachDB, which
	// runs a line that has the function, never reaches that read.
	CockroachDB25
	// PostgreSQLProfileWAL preloads pg_stat_statements for profiling tests.
	PostgreSQLProfileWAL
)

// source is where one engine's address comes from.
type source struct {
	// canonical is the variable a reader should set, and the one every
	// diagnostic names.
	canonical string
	// synonyms are older spellings still honored, in the order they are tried.
	// They exist so that a checkout configured before this package keeps
	// working; nothing new should be added here.
	synonyms []string
	// scheme, when set, is the URL scheme an address must carry. It catches
	// the configuration mistake this package cannot otherwise see: one engine's
	// address left in another engine's variable, which without the check
	// surfaces as a connection error deep inside a test.
	scheme []string
}

var sources = map[Engine]source{
	PostgreSQL: {
		canonical: "POSTGRES_TEST_DSN",
		// TEST_DB_URL was honored by two integration helpers and by nothing
		// else, so a checkout configured with it alone ran those two tests and
		// skipped every other PostgreSQL one -- silently, because a skip reads
		// as a pass. It is listed here so the spelling is known to every test
		// rather than to the two that happened to spell it out.
		synonyms: []string{"POSTGRES_URL", "POSTGRES_TEST_URL", "TEST_DATABASE_URL", "TEST_DB_URL"},
		scheme:   []string{"postgres", "postgresql"},
	},
	// The MySQL family declares its schemes because the two engines speak one
	// wire protocol: a MariaDB address left in a MySQL variable connects, and
	// the run reports MySQL coverage it never had. MariaDB also accepts the
	// mysql spelling, which is how its address is routinely written and which
	// says nothing false -- only the reverse direction is a lie about which
	// engine was covered.
	MySQL: {
		canonical: "MYSQL_TEST_URL",
		synonyms:  []string{"MYSQL_URL", "MYSQL_TEST_DSN"},
		scheme:    []string{"mysql"},
	},
	MySQLAdmin: {
		canonical: "MYSQL_ADMIN_TEST_URL",
		synonyms:  []string{"MYSQL_ADMIN_TEST_DSN"},
		scheme:    []string{"mysql"},
	},
	PostgreSQLPooled: {
		canonical: "POSTGRES_POOLED_TEST_URL",
		scheme:    []string{"postgres", "postgresql"},
	},
	TimescaleDB: {
		canonical: "TIMESCALE_TEST_URL",
		scheme:    []string{"postgres", "postgresql"},
	},
	MariaDB: {
		canonical: "MARIADB_TEST_URL",
		synonyms:  []string{"MARIADB_URL", "MARIADB_TEST_DSN"},
		scheme:    []string{"mariadb", "mysql"},
	},
	MariaDBAdmin: {
		canonical: "MARIADB_ADMIN_TEST_URL",
		synonyms:  []string{"MARIADB_ADMIN_TEST_DSN"},
		scheme:    []string{"mariadb", "mysql"},
	},
	ClickHouse: {
		canonical: "CLICKHOUSE_URL",
		scheme:    []string{"clickhouse"},
	},
	ClickHouse2410: {
		canonical: "CLICKHOUSE_24_10_TEST_URL",
		scheme:    []string{"clickhouse"},
	},
	PostgreSQLRefusingPool: {
		canonical: "POSTGRES_REFUSING_POOL_TEST_URL",
		scheme:    []string{"postgres", "postgresql"},
	},
	SQLServer: {
		canonical: "PTAH_SQLSERVER_TEST_URL",
		synonyms:  []string{"SQLSERVER_TEST_DSN"},
		scheme:    []string{"sqlserver"},
	},
	CockroachDB: {
		canonical: "COCKROACHDB_URL",
		synonyms:  []string{"COCKROACHDB_TEST_DSN"},
		scheme:    []string{"postgres", "postgresql", "cockroachdb"},
	},
	CockroachDB25: {
		canonical: "COCKROACHDB_25_TEST_URL",
		scheme:    []string{"postgres", "postgresql", "cockroachdb"},
	},
	YugabyteDB: {
		canonical: "YUGABYTEDB_URL",
		synonyms:  []string{"YUGABYTEDB_TEST_DSN"},
		scheme:    []string{"postgres", "postgresql", "yugabytedb"},
	},
	// Oracle has no synonyms: it is new here, and the whole point of this
	// package is that a second spelling of one address is how coverage goes
	// quietly missing.
	Oracle: {
		canonical: "ORACLE_TEST_URL",
		scheme:    []string{"oracle"},
	},
	OracleDev: {
		canonical: "ORACLE_DEV_TEST_URL",
		scheme:    []string{"oracle"},
	},
	OracleAdmin: {
		canonical: "ORACLE_ADMIN_TEST_URL",
		scheme:    []string{"oracle"},
	},
	Oracle23: {
		canonical: "ORACLE_23_TEST_URL",
		scheme:    []string{"oracle"},
	},
	OracleAdmin23: {
		canonical: "ORACLE_ADMIN_23_TEST_URL",
		scheme:    []string{"oracle"},
	},
	ClickHouseKeeper: {
		canonical: "CLICKHOUSE_KEEPER_TEST_URL",
		scheme:    []string{"clickhouse"},
	},
	ClickHouseDropLimit: {
		canonical: "CLICKHOUSE_DROP_LIMIT_TEST_URL",
		scheme:    []string{"clickhouse"},
	},
	ClickHouse2410DropLimit: {
		canonical: "CLICKHOUSE_24_10_DROP_LIMIT_TEST_URL",
		scheme:    []string{"clickhouse"},
	},
	MySQLSocket: {
		canonical: "MYSQL_SOCKET_TEST_URL",
		scheme:    []string{"mysql+unix"},
	},
	MariaDBSocket: {
		canonical: "MARIADB_SOCKET_TEST_URL",
		scheme:    []string{"mariadb+unix", "maria+unix", "mysql+unix"},
	},
	PostgreSQLAliased: {
		canonical: "POSTGRES_ALIASED_TEST_URL",
		scheme:    []string{"postgres", "postgresql"},
	},
	PostgreSQLAlias: {
		canonical: "POSTGRES_ALIAS_TEST_URL",
		scheme:    []string{"postgres", "postgresql"},
	},
	MySQLDevServer: {
		canonical: "MYSQL_DEV_SERVER_URL",
		scheme:    []string{"mysql"},
	},
	MariaDBDevServer: {
		canonical: "MARIADB_DEV_SERVER_URL",
		scheme:    []string{"mariadb", "mysql"},
	},
	MariaDB118: {
		canonical: "MARIADB_11_8_TEST_URL",
		scheme:    []string{"mariadb", "mysql"},
	},
	TiDB: {
		canonical: "TIDB_TEST_URL",
		scheme:    []string{"mysql"},
	},
	PostgreSQLProfileWAL: {
		canonical: "POSTGRES_PROFILE_WAL_TEST_URL",
		scheme:    []string{"postgres", "postgresql"},
	},
	PostgreSQL16: {
		canonical: "POSTGRES_16_TEST_URL",
		scheme:    []string{"postgres", "postgresql"},
	},
	MySQLFoldedServer: {
		canonical: "MYSQL_FOLDED_SERVER_URL",
		scheme:    []string{"mysql"},
	},
	MariaDBFoldedServer: {
		canonical: "MARIADB_FOLDED_SERVER_URL",
		scheme:    []string{"mariadb", "mysql"},
	},
	MySQL84FoldedServer: {
		canonical: "MYSQL_8_4_FOLDED_SERVER_URL",
		scheme:    []string{"mysql"},
	},
	MariaDB118FoldedServer: {
		canonical: "MARIADB_11_8_FOLDED_SERVER_URL",
		scheme:    []string{"mariadb", "mysql"},
	},
	MariaDBRefoldedServer: {
		canonical: "MARIADB_REFOLDED_SERVER_URL",
		scheme:    []string{"mariadb", "mysql"},
	},
	PostgreSQL13: {
		canonical: "POSTGRES_13_TEST_URL",
		scheme:    []string{"postgres", "postgresql"},
	},
	MySQLCleanup: {
		canonical: "MYSQL_CLEANUP_TEST_DSN",
		scheme:    []string{"mysql"},
	},
	PostgreSQLRealmDev: {
		canonical: "PTAH_ATLAS_REFERENCE_POSTGRES_REALM_DEV_URL",
		scheme:    []string{"postgres", "postgresql"},
	},
	MySQLPartialRevokesServer: {
		canonical: "MYSQL_PARTIAL_REVOKES_SERVER_URL",
		scheme:    []string{"mysql"},
	},
	MySQLGTIDServer: {
		canonical: "MYSQL_GTID_SERVER_URL",
		scheme:    []string{"mysql"},
	},
}

// String names the engine as its canonical variable does.
func (e Engine) String() string {
	if s, ok := sources[e]; ok {
		return s.canonical
	}
	return fmt.Sprintf("Engine(%d)", int(e))
}

// URL returns the address of a live engine for this run, and skips the test
// when none is configured.
//
// The skip names the canonical variable, so a reader who sees it knows what to
// set. It does not list the synonyms: they exist for checkouts configured
// before this package, and telling a new reader about them would spread the
// spellings this package exists to collapse.
func URL(tb testing.TB, engine Engine) string {
	tb.Helper()

	address, err := Lookup(engine)
	if err != nil {
		tb.Fatalf("dbtarget: %v", err)
	}
	if address == "" {
		tb.Skipf("dbtarget: set %s to run this test against a live %s", engine, engineName(engine))
	}
	return address
}

// Lookup returns the address configured for an engine, or the empty string
// when none is. It is for the callers that decide their own skip, and for the
// gate that checks CI configures what it claims to.
//
// A value carrying another engine's scheme is an error rather than an empty
// answer: the variable was set, so silently skipping would report the run as
// covering an engine nobody configured.
func Lookup(engine Engine) (string, error) {
	src, ok := sources[engine]
	if !ok {
		return "", fmt.Errorf("unknown engine %d", int(engine))
	}

	for _, name := range append([]string{src.canonical}, src.synonyms...) {
		value := strings.TrimSpace(os.Getenv(name))
		if value == "" {
			continue
		}
		if err := checkScheme(src, name, value); err != nil {
			return "", err
		}
		return withScheme(src, value), nil
	}
	return "", nil
}

// withScheme adds the engine's own scheme to an address that carries none.
//
// A synonym spelled _DSN holds the driver form, and this function's callers
// hand what they get to dbschema.ConnectToDatabase, which refuses a schemeless
// address. Returning the raw value made a supported legacy spelling fail the
// run instead of connecting. The first declared scheme is the engine's own;
// the rest are spellings it also answers to.
func withScheme(src source, value string) string {
	if len(src.scheme) == 0 || strings.Contains(value, "://") {
		return value
	}
	return src.scheme[0] + "://" + value
}

// checkScheme refuses an address whose scheme is not one the engine speaks.
func checkScheme(src source, name, value string) error {
	if len(src.scheme) == 0 {
		return nil
	}
	scheme, _, found := strings.Cut(value, "://")
	if !found {
		// A driver-specific DSN carries no scheme. MySQL's is the shape this
		// allows for, and an engine that wants schemes checked at all still
		// accepts one rather than guessing at the value's dialect.
		return nil
	}
	if slices.Contains(src.scheme, scheme) {
		return nil
	}
	return fmt.Errorf("%s carries scheme %q, which %s does not speak; it names %s",
		name, scheme, src.canonical, strings.Join(src.scheme, " or "))
}

// engineName renders an engine for a human-facing message.
func engineName(engine Engine) string {
	if name, ok := engineNames[engine]; ok {
		return name
	}
	return engine.String()
}

// engineNames are the names engineName gives each engine.
var engineNames = map[Engine]string{
	PostgreSQL:             "PostgreSQL",
	MySQL:                  "MySQL",
	MySQLAdmin:             "MySQL with an administrative account",
	PostgreSQLPooled:       "PostgreSQL behind a transaction-pooling proxy",
	PostgreSQLRefusingPool: "PostgreSQL behind a transaction-pooling proxy that refuses search_path at startup",
	TimescaleDB:            "PostgreSQL with the TimescaleDB extension",
	MariaDB:                "MariaDB",
	MariaDBAdmin:           "MariaDB with an administrative account",
	ClickHouse:             "ClickHouse",
	ClickHouse2410:         "ClickHouse 24.10 server",
	SQLServer:              "SQL Server",
	CockroachDB:            "CockroachDB",
	CockroachDB25:          "CockroachDB 25.4 server",
	YugabyteDB:             "YugabyteDB",
	Oracle:                 "Oracle",
	OracleDev:              "Oracle account used as a dev database",
	OracleAdmin:            "Oracle with an administrative account",
	MySQLSocket:            "MySQL through its Unix socket",
	MariaDBSocket:          "MariaDB through its Unix socket",
	PostgreSQLAliased:      "PostgreSQL database that the pooler also serves under another name",
	PostgreSQLAlias:        "PostgreSQL database reached through the pooler under another name",
	MySQLDevServer:         "second MySQL server",
	MariaDBDevServer:       "second MariaDB server",
	MariaDB118:             "MariaDB 11.8 server with an administrative account",
	TiDB:                   "TiDB server with an administrative account",
	PostgreSQLProfileWAL:   "PostgreSQL server with pg_stat_statements preloaded",
	PostgreSQL16:           "PostgreSQL 16 server with an administrative account",
	PostgreSQL13:           "PostgreSQL 13 server with an administrative account",
	MySQLFoldedServer:      "MySQL server that folds names to lower case",
	MariaDBFoldedServer:    "MariaDB server that folds names to lower case",
	MySQL84FoldedServer:    "MySQL 8.4 server that folds names to lower case",
	MariaDB118FoldedServer: "MariaDB 11.8 server that folds names to lower case",
	MariaDBRefoldedServer:  "MariaDB server whose lower_case_table_names was raised after its names were created",
	MySQLCleanup:           "MySQL database a test drops every table of",
	PostgreSQLRealmDev:     "PostgreSQL dev database with no search_path for the reference tests",

	MySQLPartialRevokesServer: "MySQL server started with partial_revokes on",
	MySQLGTIDServer:           "MySQL server that enforces GTID consistency",
	Oracle23:                  "Oracle 23 server",
	OracleAdmin23:             "Oracle 23 with an administrative account",
	ClickHouseKeeper:          "ClickHouse server with Keeper",
	ClickHouseDropLimit:       "ClickHouse server whose configuration limits the size of a dropped table",
	ClickHouse2410DropLimit:   "ClickHouse 24.10 server whose configuration limits the size of a dropped table",
}

// DriverDSN returns the address in the form a raw database/sql driver parses,
// and skips the test when none is configured.
//
// It exists because two different consumers want two different strings for the
// same server. Ptah connects through a URL carrying the engine's scheme, and
// that is what URL answers with. go-sql-driver/mysql reads a mysql:// prefix
// as part of the username, and pgx does not parse cockroachdb:// at all, so a
// test opening the driver directly needs the scheme gone.
//
// The DSN spelling of a variable is preferred when one is set, because that is
// a value someone wrote in driver form deliberately. Otherwise the scheme is
// removed from the URL form, which is exactly the transformation the two
// spellings differ by.
func DriverDSN(tb testing.TB, engine Engine) string {
	tb.Helper()

	address, err := LookupDriverDSN(engine)
	if err != nil {
		tb.Fatalf("dbtarget: %v", err)
	}
	if address == "" {
		tb.Skipf("dbtarget: set %s to run this test against a live %s", engine, engineName(engine))
	}
	return address
}

// LookupDriverDSN returns the driver-form address, or the empty string when
// none is configured.
func LookupDriverDSN(engine Engine) (string, error) {
	src, ok := sources[engine]
	if !ok {
		return "", fmt.Errorf("unknown engine %d", int(engine))
	}

	// A variable whose name ends in _DSN holds a value someone wrote for the
	// driver. Prefer it over deriving one -- but check it, and derive from it
	// if it turns out to carry a scheme after all. Returning it unread let a
	// URL left in the wrong variable reach the driver whole: a raw MySQL
	// consumer read the scheme as part of the username and pgx refused the
	// wrong one, so a misassigned engine surfaced as a credential failure
	// naming nothing about the actual mistake.
	for _, name := range append([]string{src.canonical}, src.synonyms...) {
		if !strings.HasSuffix(name, "_DSN") {
			continue
		}
		value := strings.TrimSpace(os.Getenv(name))
		if value == "" {
			continue
		}
		if err := checkScheme(src, name, value); err != nil {
			return "", err
		}
		return driverForm(engine, value), nil
	}

	address, err := Lookup(engine)
	if err != nil || address == "" {
		return "", err
	}
	return driverForm(engine, address), nil
}

// driverForm renders an address in the grammar the engine's driver parses.
//
// There is no single "driver form". go-sql-driver wants a network address with
// no scheme at all; pgx wants a PostgreSQL URL; go-mssqldb and clickhouse-go
// each want their own scheme in front of one. Deciding this by looking at the
// scheme string handed two of those drivers something they cannot parse, so
// the question is asked of the engine, which is what actually determines the
// driver.
func driverForm(engine Engine, address string) string {
	switch engine {
	case MySQL, MySQLAdmin, MariaDB, MariaDBAdmin, MySQLDevServer, MariaDBDevServer, MariaDB118, TiDB,
		MySQLFoldedServer, MariaDBFoldedServer, MySQL84FoldedServer, MariaDB118FoldedServer, MariaDBRefoldedServer,
		MySQLCleanup, MySQLPartialRevokesServer, MySQLGTIDServer:
		return mysqlNetworkDSN(address)
	case MySQLSocket, MariaDBSocket:
		// The socket form is Ptah's to read, so it is read by the parser Ptah
		// connects with: the path is the socket and `database` names the
		// database, which no splice of the URL can recover.
		parsed, err := atlasurl.ParseMySQLURL(address)
		if err != nil {
			return address
		}
		return parsed.DSN()
	case CockroachDB, YugabyteDB:
		// pgx does not parse these aliases, and rewriting rather than removing
		// is what dbschema does for the same reason.
		return postgresWireURL(address)
	}
	// Every other engine's driver reads the address as it stands: pgx parses
	// postgres:// and postgresql://, go-mssqldb parses sqlserver://, and
	// clickhouse-go parses clickhouse://.
	//
	// Removing a scheme is the exception, asked for by engine, rather than the
	// rule. That way round is what matters: while stripping was the default
	// and keeping was the exception, two drivers nobody had thought to list
	// were handed an address they cannot parse.
	return address
}

// postgresWireURL rewrites a PostgreSQL-family alias to the scheme pgx reads.
func postgresWireURL(address string) string {
	scheme, rest, found := strings.Cut(address, "://")
	if !found {
		return address
	}
	switch scheme {
	case "cockroachdb", "yugabytedb":
		return "postgres://" + rest
	}
	return address
}

// mysqlNetworkDSN renders a MySQL-family address in the form
// go-sql-driver/mysql parses: user:pass@tcp(host:port)/db.
//
// Removing the scheme is not enough. A conventional mysql://root:pass@host/db
// becomes root:pass@host/db, which that driver does not accept, so an address
// Ptah itself resolves failed to open unless the operator happened to have
// written the driver's own network form already.
//
// The address is read by atlasurl.ParseMySQLURL, the parser Ptah connects
// with, so the raw-driver tests open the database the URL consumers open: the
// credentials are decoded as every URL consumer decodes them, an address
// already in the driver's own form is handed on as written, and a server URL
// naming no database keeps the separator the driver's grammar requires.
func mysqlNetworkDSN(address string) string {
	parsed, err := atlasurl.ParseMySQLURL(address)
	if err != nil {
		_, rest, found := strings.Cut(address, "://")
		if !found {
			return address
		}
		return rest
	}
	return parsed.DSN()
}

// Engines returns every engine this package knows, in declaration order, so a
// gate can enumerate them without repeating the list. An engine left out is an
// engine whose variables the gates over this list do not know.
func Engines() []Engine {
	return []Engine{
		PostgreSQL, MySQL, MySQLAdmin, PostgreSQLPooled, TimescaleDB, MariaDB, MariaDBAdmin,
		ClickHouse, SQLServer, CockroachDB, YugabyteDB, Oracle, OracleDev, OracleAdmin,
		MySQLSocket, MariaDBSocket, PostgreSQLAliased, PostgreSQLAlias,
		MySQLDevServer, MariaDBDevServer, MariaDB118, TiDB, PostgreSQL16, PostgreSQL13,
		MySQLFoldedServer, MariaDBFoldedServer, MySQL84FoldedServer, MariaDB118FoldedServer,
		MariaDBRefoldedServer, ClickHouse2410, PostgreSQLRefusingPool, MySQLCleanup, PostgreSQLRealmDev,
		MySQLPartialRevokesServer, MySQLGTIDServer, Oracle23, OracleAdmin23, ClickHouseKeeper,
		ClickHouseDropLimit, ClickHouse2410DropLimit,
		CockroachDB25, PostgreSQLProfileWAL,
	}
}

// Variables returns every variable name an engine answers to, canonical first.
// The gate that checks a workflow configures what it claims uses this.
func Variables(engine Engine) []string {
	src, ok := sources[engine]
	if !ok {
		return nil
	}
	return append([]string{src.canonical}, src.synonyms...)
}
