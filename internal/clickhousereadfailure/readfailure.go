// Package clickhousereadfailure says which setting of a ClickHouse session
// made a read of the session fail: a limit, a setting the server does not
// know, a value it cannot read, or one that refuses or empties every query.
// The connector's first read of a connection and the replay guard's read of
// the session's settings both explain their failures with [Hint], so the two
// cannot name different causes for one error. Every other read of a
// connection the connector opens names the limit that stops it through
// [Connector], which applies [Explain] below every caller: the clean check,
// the shadow catalog read, the revision reads and the cleanup listing cannot
// each be left to remember it. A statement the connector runs without rows,
// such as the write of a revision, names the limit that stops it the same way.
//
// The package imports clickhouse-go for its exception type and
// internal/clickhouselimits for the limit names, and nothing that imports a
// connector or the replay guard.
package clickhousereadfailure

import (
	"errors"
	"regexp"
	"slices"
	"strings"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"

	"ptah.run/internal/clickhouselimits"
)

// Origin is what the caller knows of where the session's settings come from.
// The zero value is [UnknownURL].
type Origin struct {
	// urlSettings are the settings the URL's query string sends, sorted.
	urlSettings []string
	// urlKnown reports that urlSettings lists the URL's settings, none
	// included.
	urlKnown bool
	// statement is the text of the statement that failed, where the caller
	// holds it; see [Origin.running].
	statement string
	// clause names the SETTINGS clause of the statement that may have set the
	// limit, as a place to check; see [Origin.setByStatement].
	clause string
}

// FromURL is the origin of a session whose URL's query string sends settings,
// sorted, which may be none.
func FromURL(settings []string) Origin {
	return Origin{urlSettings: settings, urlKnown: true}
}

// UnknownURL is the origin of a session whose URL the caller does not hold,
// such as the replay guard's, which reads the session it is handed.
func UnknownURL() Origin {
	return Origin{}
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
// session stops it. Measured on both lines at the first read: 165 for
// max_temporary_columns=1, 167 for max_ast_depth=1, 168 for
// max_ast_elements=1, 306 for max_parser_depth=1 and 718 for
// max_parser_backtracks=1. 396 (TOO_MANY_ROWS_OR_BYTES) for
// max_result_bytes=1, at the first read on 26.11 and at the replay guard's
// read of system.settings on 24.10, and 241 (MEMORY_LIMIT_EXCEEDED) for
// max_memory_usage=1 at the guard's read on 26.11, where the first read
// passes. 167 is max_ast_depth=10 at the guard's read on both lines, and 161
// (TOO_MANY_COLUMNS) is max_columns_to_read=1 to 4 there, since that read
// reads 5 columns, with the first read passing.
//
// The reads of the dev database fail with codes of their own, measured on
// both lines with a checkpoint of a history of 30 tables. 161 is
// max_columns_to_read=1 to 4 at the clean check, whose reads take 4 and 5
// columns, 5 and 6 at the cleanup listing, which reads 7, 7 to 9 at the read
// of the revision table, which reads 10, and 10 at the shadow catalog read of
// the tables, which reads 11. 191 (SET_SIZE_LIMIT_EXCEEDED) is
// max_rows_in_set=1 to 4 at the clean check, whose IN set holds 5 rows, and
// max_bytes_in_set up to 10000 on 26.11 and 6000 on 24.10 there; no value
// that passes the clean check stops a later read. 166
// (TOO_MANY_TEMPORARY_NON_CONST_COLUMNS) is max_temporary_non_const_columns=1
// at the clean check and 10 at the guard's read. 164 (READONLY) is readonly=1
// or 2 at the CREATE of the revision table, where every read before it
// passes, and the server's message names no setting.
var limitCodes = []int32{161, 164, 165, 166, 167, 168, 191, 241, 306, 396, 718}

// limitMessages tell a limit apart where its code is shared: code 36 with
// "Query tree is too big" for max_expanded_ast_elements=0, which is also the
// code of a value the server cannot read, and code 62 with "Max query size
// exceeded" for max_query_size=1, which is also the code of a syntax error.
// Measured on both lines at the first read.
var limitMessages = []string{expandedTreeMessage, "Max query size exceeded"}

// expandedTreeMessage opens the message of max_expanded_ast_elements.
const expandedTreeMessage = "Query tree is too big"

// memoryLimitCode is the code the server fails a query with when memory runs
// out (MEMORY_LIMIT_EXCEEDED), under a limit of the session or of the server.
const memoryLimitCode = 241

// memoryLimits are the settings a code 241 message names by its spelling.
// Measured on 26.11 and 24.10: max_memory_usage reads "Query memory limit
// exceeded" and "Memory limit (for query) exceeded", max_memory_usage_for_user
// "User memory limit exceeded" and "Memory limit (for user) exceeded", and the
// server's max_server_memory_usage, set in its configuration, "(total) memory
// limit exceeded" and "Memory limit (total) exceeded".
var memoryLimits = []struct {
	spellings []string
	setting   string
}{
	{spellings: []string{"Query memory limit exceeded", "Memory limit (for query) exceeded"}, setting: "max_memory_usage"},
	{spellings: []string{"User memory limit exceeded", "Memory limit (for user) exceeded"}, setting: "max_memory_usage_for_user"},
}

// serverMemorySpellings are the code 241 messages of the server's own memory
// limit, which no setting of the session raises.
var serverMemorySpellings = []string{"(total) memory limit exceeded", "Memory limit (total) exceeded"}

// timeLimitCode is the code the server fails a query with when a time limit
// stops it (TIMEOUT_EXCEEDED). Measured on both lines, max_execution_time =
// 0.000001 fails the first read with it, from the URL or from a settings
// profile, and on 24.10 so does max_execution_time=-inf, which the server
// reads as a maximum of -9223372036854.775 seconds.
const timeLimitCode = 159

// timeLimitSettings are the settings whose breach is [timeLimitCode].
var timeLimitSettings = []string{"max_execution_time", "max_execution_time_leaf"}

// settingsOfTheUser is where the settings of a session come from beside the
// URL. Measured on 26.12 and 24.10, CREATE USER u SETTINGS max_ast_depth = 5 sets
// a limit as a profile does, and so does CREATE ROLE r SETTINGS for a role the
// user has.
const settingsOfTheUser = "the settings of the connection's user, its roles or its profile"

// serverDefault is where a limit comes from that neither the URL nor the user
// sets. It can stop a statement on a server nobody configured:
// max_query_size is 262144 bytes there, so a CREATE VIEW longer than 256 KiB is
// refused with code 62, and max_ast_elements is 50000.
const serverDefault = "the server's default"

// Hint says what made a read of a session fail, given what origin knows of
// the session's settings:
//
//   - a setting the server does not know, named where the server's message
//     names it. A settings profile cannot hold one, since the server refuses
//     to create a profile that does;
//   - a limit the statement's own SETTINGS clause sets, where origin holds the
//     statement's text ([Origin.running]) and the clause gives the maximum the
//     server reports. The statement's value takes the place of every other one,
//     so nothing else is named. A clause of a subquery that gives that maximum,
//     and a value that cannot be compared with it, are one of the places below;
//   - a time limit, in the URL's time limits where it sets one, in the settings
//     of the connection's user, its roles or its profile or in the server's
//     default. The server does not say which of them holds, so the hint names
//     the places to check;
//   - a setting the read sets and the session may not change, under
//     readonly or a constraint of the user, a role or the settings profile;
//   - another limit the read exceeds, in the same places. A limit is a name
//     [clickhouselimits.IsLimit] reports, one the replay guard refuses included,
//     so the hint names no setting the guard does not read as a limit;
//   - a setting value the server cannot read, in the URL's query string, with
//     its settings named where origin knows them;
//   - otherwise one of the settings [readSettingsHint] names.
//
// Where origin does not know the URL, its query string is one of the places. It
// names settings only, since a value can be a secret.
func Hint(err error, origin Origin) string {
	var exception *clickhousedriver.Exception
	if !errors.As(err, &exception) {
		return readSettingsHint
	}
	if hint, ok := limitHint(exception, origin, "the read"); ok {
		return hint
	}
	switch {
	case exception.Code == unknownSettingCode:
		if match := unknownSettingName.FindStringSubmatch(exception.Message); match != nil {
			return "the URL's query string names " + match[1] + ", a setting this server does not know: remove it from the URL"
		}
		return "the URL's query string names a setting this server does not know: remove it from the URL"
	case slices.Contains(unreadableValueCodes, exception.Code) || strings.HasPrefix(exception.Message, unreadableEnumValue):
		return origin.unreadableValue()
	default:
		return readSettingsHint
	}
}

// readonlySettingName reads the setting a read-only session refuses to change
// out of the server's message, which both lines word as "Cannot modify
// 'show_table_uuid_in_table_create_query_if_not_nil' setting in readonly
// mode", code 164.
var readonlySettingName = regexp.MustCompile(`Cannot modify '([^']+)' setting in readonly mode`)

// constraintCode is the code the server refuses a setting with when a
// constraint of the user's settings profile forbids the value
// (SETTING_CONSTRAINT_VIOLATION).
const constraintCode = 452

// constrainedSettingName reads the constrained setting out of a code 452
// message. Measured on both lines: "Setting X should not be changed" for a
// READONLY or CONST constraint, and "Setting X shouldn't be less than 1" for a
// MIN one.
var constrainedSettingName = regexp.MustCompile(`Setting (\S+) (?:should not|shouldn't)`)

// refusedSettingHint names the setting the session may not change where
// stopped, a read or a statement, sets one the server refuses: readonly
// forbids every change, with code 164 and a message naming the setting, and a
// constraint of the settings profile forbids the value, with code 452. Neither
// is a limit the read exceeded, so the hint says what refuses the change. It
// reports whether exception is such a refusal.
func refusedSettingHint(exception *clickhousedriver.Exception, origin Origin, stopped string) (string, bool) {
	if match := readonlySettingName.FindStringSubmatch(exception.Message); exception.Code == 164 && match != nil {
		return "the session may not change " + match[1] + ", which " + stopped + " sets: a read-only setting in " +
			listed(origin.places(func(name string) bool { return name == "readonly" })) + " forbids it", true
	}
	if match := constrainedSettingName.FindStringSubmatch(exception.Message); exception.Code == constraintCode && match != nil {
		return "the session may not change " + match[1] + ", which " + stopped + " sets: a constraint on it in " +
			settingsOfTheUser + " forbids the value", true
	}
	return "", false
}

// limitHint names the limit that stopped stopped, a read or a statement: a
// time limit or another one, or the setting the session may not change
// ([refusedSettingHint]). It reports whether exception is a limit's or such a
// refusal.
func limitHint(exception *clickhousedriver.Exception, origin Origin, stopped string) (string, bool) {
	if hint, ok := refusedSettingHint(exception, origin, stopped); ok {
		return hint, true
	}
	stops, mayStop := origin.setByStatement(exception)
	if len(stops) > 0 {
		return stopped + "'s own SETTINGS clause sets " + strings.Join(stops, " and ") + ", the limit that stopped it", true
	}
	if len(mayStop) > 0 {
		origin.clause = "a SETTINGS clause of " + stopped + " (" + strings.Join(mayStop, ", ") + ")"
	}
	switch {
	case exception.Code == memoryLimitCode:
		return memoryHint(exception.Message, origin, stopped), true
	case exception.Code == timeLimitCode:
		return "a time limit in " + origin.where(func(name string) bool { return slices.Contains(timeLimitSettings, name) }) +
			" stopped " + stopped, true
	case slices.Contains(limitCodes, exception.Code) ||
		slices.ContainsFunc(limitMessages, func(message string) bool { return strings.Contains(exception.Message, message) }):
		return "a limit in " + origin.where(clickhouselimits.IsLimit) + " stopped " + stopped, true
	default:
		return "", false
	}
}

// memoryHint names the memory limit a code 241 message reports: the server's,
// which max_server_memory_usage in its configuration sets, or the setting of
// the query's or the user's limit. A spelling it does not know names the
// session's limits, as another limit's code does.
func memoryHint(message string, origin Origin, stopped string) string {
	if slices.ContainsFunc(serverMemorySpellings, func(spelling string) bool { return strings.Contains(message, spelling) }) {
		return "the server's memory limit, max_server_memory_usage in its configuration, stopped " + stopped +
			": no setting of the session raises it"
	}
	for _, limit := range memoryLimits {
		if !slices.ContainsFunc(limit.spellings, func(spelling string) bool { return strings.Contains(message, spelling) }) {
			continue
		}
		if !origin.urlKnown {
			return limit.setting + " in " + origin.where(clickhouselimits.IsLimit) + " stopped " + stopped
		}
		return "a limit in " + origin.where(func(name string) bool { return name == limit.setting }) +
			" stopped " + stopped
	}
	return "a limit in " + origin.where(clickhouselimits.IsLimit) + " stopped " + stopped
}

// where names the places a limit that limit reports can come from: a clause of
// the statement that may set it, those of [Origin.places], and the server's
// default. The server's message does not say which of them holds the value, so
// each is a place to check.
func (o Origin) where(limit func(string) bool) string {
	var places []string
	if o.clause != "" {
		places = append(places, o.clause)
	}
	return listed(append(append(places, o.places(limit)...), serverDefault))
}

// places are the places somebody sets a setting that limit reports: in the
// URL's settings of that kind, named, where there are any, or in the URL's query
// string where origin does not know it, and in the [settingsOfTheUser].
func (o Origin) places(limit func(string) bool) []string {
	if !o.urlKnown {
		return []string{"the URL's query string", settingsOfTheUser}
	}
	limits := slices.DeleteFunc(slices.Clone(o.urlSettings), func(name string) bool { return !limit(name) })
	if len(limits) == 0 {
		return []string{settingsOfTheUser}
	}
	return []string{"the URL's settings " + strings.Join(limits, ", "), settingsOfTheUser}
}

// listed joins places for a sentence that puts "in" in front of the first.
func listed(places []string) string {
	last := len(places) - 1
	if last <= 0 {
		return strings.Join(places, "")
	}
	return strings.Join(places[:last], ", in ") + " or in " + places[last]
}

// unreadableValue says to check the values of the URL's settings, named where
// origin knows them. A URL that sends no setting holds no such value, so the
// hint is [readSettingsHint] for it.
func (o Origin) unreadableValue() string {
	switch {
	case !o.urlKnown:
		return "the server cannot read a setting value in the URL's query string: check the values it sends"
	case len(o.urlSettings) == 0:
		return readSettingsHint
	default:
		return "the server cannot read a setting value in the URL's query string: check the values of " +
			strings.Join(o.urlSettings, ", ")
	}
}
