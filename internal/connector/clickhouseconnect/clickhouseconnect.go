// Package clickhouseconnect connects to ClickHouse through clickhouse-go's
// database/sql driver.
package clickhouseconnect

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strings"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/connector"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/devclean/clickhousereplay"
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

// Open opens the pool through clickhouse-go.
func (Service) Open(ctx context.Context, request connector.Request) (*connector.Pool, error) {
	db, err := connector.OpenDB(request.Dialect.Driver, convertClickHouseURL(request.URL))
	if err != nil {
		return nil, err
	}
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

// readSettingsHint names the settings that make the server refuse or empty
// every query of the session, the first read of a connection included. The
// driver sends each query parameter of the URL it does not know as a setting,
// and a settings profile of the user sets them too. Measured on 26.11 and
// 24.10 over a connection that pings: with offset = 1 or
// additional_result_filter = '0', SELECT version() returns no row; with
// dialect = 'kusto' the server refuses it (code 344 on 26.11, a syntax error
// on 24.10), and with use_query_cache = 1 as well (code 704). Neither error
// names the setting.
const readSettingsHint = "the server refuses or empties every query of a session whose URL query string or " +
	"settings profile sets dialect to anything but clickhouse, use_query_cache, offset, page or " +
	"additional_result_filter: remove the setting from the URL or the profile"

// unknownSettingCode is the code the server fails a query with when the
// session sends a setting the server does not know (UNKNOWN_SETTING).
// Measured on 24.10, a URL that ends in ?insert_select_deduplicate=auto, a
// setting 26.11 has, fails the connection's first read with it, and both
// lines fail it for a name neither has.
const unknownSettingCode = 115

// unknownSettingName reads the setting's name out of the server's message,
// which both lines word as "Unknown setting 'insert_select_deduplicate'".
var unknownSettingName = regexp.MustCompile(`Unknown setting '([^']+)'`)

// unreadableValueCodes are the codes the server fails a query with when it
// cannot read the value of a setting the session sends. Measured on 26.11 and
// 24.10 at the first read: 27 for max_query_size=1000.5, 0x100 or abc and for
// max_execution_time=1s; 72 for max_query_size=-1, and on 26.11 for
// max_execution_time=abc; 467 for a Bool such as flatten_nested=maybe; 19 for
// a character such as format_csv_delimiter=ab; 36 for an unknown
// session_timezone, on 26.11 for max_execution_time=-1 or 1e300 and for a
// format_avro_schema_registry_url it cannot parse as a URI; and 1000 for that
// URI on 24.10. Code 36 is a limit's too, which [limitMessages] tell apart. A
// settings profile cannot hold such a value: both lines refuse to create one
// that does, with the same codes.
var unreadableValueCodes = []int32{19, 27, 36, 72, 467, 1000}

// unreadableEnumValue opens the server's message for a value outside a
// setting's enumeration, which comes with a code of the enumeration's own.
// Measured on both lines: 418 for join_algorithm=x, 145 for
// read_overflow_mode=x, 557 for union_default_mode=x and 36 for
// send_logs_level=x.
const unreadableEnumValue = "Unexpected value of "

// limitCodes are the codes the server fails a query with when a limit of the
// session stops it before it runs. Measured on both lines at the first read:
// 165 for max_temporary_columns=1, 167 for max_ast_depth=1, 168 for
// max_ast_elements=1, 306 for max_parser_depth=1 and 718 for
// max_parser_backtracks=1.
var limitCodes = []int32{165, 167, 168, 306, 718}

// limitMessages tell a limit apart where its code is shared: code 36 with
// "Query tree is too big" for max_expanded_ast_elements=0, which is also the
// code of a value the server cannot read, and code 62 with "Max query size
// exceeded" for max_query_size=1, which is also the code of a syntax error.
// Measured on both lines at the first read.
var limitMessages = []string{"Query tree is too big", "Max query size exceeded"}

// timeLimitCode is the code the server fails a query with when a time limit
// stops it (TIMEOUT_EXCEEDED). Measured on both lines, max_execution_time =
// 0.000001 fails the first read with it, from the URL or from a settings
// profile, and on 24.10 so does max_execution_time=-inf, which the server
// reads as a maximum of -9223372036854.775 seconds.
const timeLimitCode = 159

// timeLimitSettings are the settings whose breach is [timeLimitCode].
var timeLimitSettings = []string{"max_execution_time", "max_execution_time_leaf"}

// profileOfTheUser is where the settings of a session come from beside the
// URL.
const profileOfTheUser = "the settings profile of the connection's user"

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

// readFailureHint says what makes the first read of a session fail, given
// settings, the settings the URL's query string sends:
//
//   - a setting the server does not know, named where the server's message
//     names it. A settings profile cannot hold one, since the server refuses
//     to create a profile that does;
//   - a time limit, in the URL's time limits where it sets one and in the
//     settings profile of the connection's user;
//   - another limit the read exceeds, in the URL's limits ([urlLimits]) and
//     in the settings profile;
//   - a setting value the server cannot read, with the URL's settings named;
//   - otherwise one of the settings [readSettingsHint] names.
//
// It names settings only, since a value can be a secret.
func readFailureHint(err error, settings []string) string {
	var exception *clickhousedriver.Exception
	if !errors.As(err, &exception) {
		return readSettingsHint
	}
	timeLimits := slices.DeleteFunc(slices.Clone(settings), func(name string) bool {
		return !slices.Contains(timeLimitSettings, name)
	})
	switch {
	case exception.Code == unknownSettingCode:
		if match := unknownSettingName.FindStringSubmatch(exception.Message); match != nil {
			return "the URL's query string names " + match[1] + ", a setting this server does not know: remove it from the URL"
		}
		return "the URL's query string names a setting this server does not know: remove it from the URL"
	case exception.Code == timeLimitCode:
		return "a time limit in " + inURLOrProfile(timeLimits) + " stopped the first read"
	case slices.Contains(limitCodes, exception.Code) ||
		slices.ContainsFunc(limitMessages, func(message string) bool { return strings.Contains(exception.Message, message) }):
		return "a limit in " + inURLOrProfile(urlLimits(settings)) + " stopped the first read"
	case len(settings) > 0 && (slices.Contains(unreadableValueCodes, exception.Code) ||
		strings.HasPrefix(exception.Message, unreadableEnumValue)):
		return "the server cannot read a setting value in the URL's query string: check the values of " +
			strings.Join(settings, ", ")
	default:
		return readSettingsHint
	}
}

// urlLimits are the settings of settings that the dev session guard allows as
// a bound of the work ([clickhousereplay.IsLimit]), or all of settings where
// none is: one list decides what a limit is for both, so the hint cannot name
// a setting the guard does not read as one.
func urlLimits(settings []string) []string {
	limits := slices.DeleteFunc(slices.Clone(settings), func(name string) bool { return !clickhousereplay.IsLimit(name) })
	if len(limits) == 0 {
		return settings
	}
	return limits
}

// inURLOrProfile says where a limit that stops the first read is set: in the
// URL's settings named, where there are any, or in the settings profile of the
// connection's user.
func inURLOrProfile(settings []string) string {
	if len(settings) == 0 {
		return profileOfTheUser
	}
	return "the URL's settings " + strings.Join(settings, ", ") + " or in " + profileOfTheUser
}

// Describe reads the version and the database the URL selects, or the
// session's current one when the URL names none.
func (Service) Describe(
	ctx context.Context,
	opened *connector.Pool,
	request connector.Request,
	info catalog.ServerInfo,
) (catalog.ServerInfo, error) {
	db := opened.DB
	var version string
	if err := db.QueryRowContext(ctx, "SELECT version()").Scan(&version); err != nil {
		return info, fmt.Errorf("failed to get ClickHouse version: %w; %s", err, readFailureHint(err, urlSettings(request.URL)))
	}
	info.Version = version

	parsedURL := request.Parsed
	if parsedURL.Path != "" && len(parsedURL.Path) > 1 {
		info.Schema = parsedURL.Path[1:]
	} else {
		var dbName string
		if err := db.QueryRowContext(ctx, "SELECT currentDatabase()").Scan(&dbName); err != nil {
			return info, fmt.Errorf("failed to get current ClickHouse database name: %w", err)
		}
		info.Schema = dbName
	}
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
	return clickhouse.NewClickHouseReaderWithCapabilities(runner, info.Schema, info.Version, info.Capabilities)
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
