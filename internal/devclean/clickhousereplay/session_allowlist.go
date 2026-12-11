package clickhousereplay

import (
	"fmt"
	"io"
	"math/big"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// The dev connection carries settings the history does not: clickhouse-go
// sends each query parameter of the dev URL it does not know as a setting,
// and a settings profile of the connection's user sets its own. Production
// runs the history under its own settings, so a replay under others does not
// show what the history does, and a list of the settings that change it
// cannot be closed. Measured on 26.11.2.4 and 24.10.4.191, under each of
// these every statement of a history succeeds while the server does other
// work than the history asks for:
//
//   - wait_for_async_insert = 0 returns an INSERT whose throwIf fires with
//     success and stores nothing (with async_insert = 1 on 24.10, where it is
//     off by default);
//   - input_format_allow_errors_num = 100 drops a CSV row the server cannot
//     parse, input_format_csv_skip_first_lines = 1 drops the first row, and
//     input_format_csv_use_default_on_bad_values = 1 stores 0 for x;
//   - materialized_views_ignore_errors = 1 leaves a view's target without the
//     rows, and materialize_skip_indexes_on_insert = 0 skips an index
//     expression that fails;
//   - alter_sync = 0 and lightweight_deletes_sync = 0 return before a mutation
//     that fails;
//   - ignore_drop_queries_probability = 1 returns DROP TABLE with success and
//     keeps the table;
//   - create_index_ignore_unique = 1 and
//     compatibility_ignore_auto_increment_in_create_table = 1 accept a
//     statement the server refuses otherwise, and drop part of it;
//   - flatten_nested = 0 keeps a Nested column that the server otherwise
//     splits into arrays, and session_timezone = 'America/New_York' stores
//     2026-01-01 05:00:00 UTC for toDateTime('2026-01-01 00:00:00').
//
// Measured end to end as well: join_use_nulls,
// schema_inference_make_columns_nullable, cast_keep_nullable,
// aggregate_functions_null_for_empty (26.11) and default_table_engine change
// the column types or the engine a statement creates;
// type_json_skip_invalid_typed_paths, insert_allow_materialized_columns,
// date_time_input_format and the allow_suspicious_*, allow_experimental_* and
// allow_deprecated_* families turn a failure into a success; input_format_defaults_for_omitted_fields,
// optimize_on_insert and transform_null_in change the rows. The settings
// that change a column's type, the defaults of a format, a function's result
// or what an INSERT accepts number more than 150 on 26.11.
//
// So the guard refuses every setting the session changes from the server's
// default, on every run, a run that trusts its SQL included, unless the
// setting only bounds or reports the work ([sessionSettingAllowed]). A history
// that needs another one sets it with SET or SETTINGS, which the rules for a
// statement read, and production runs that statement the same way.
//
// No setting that splits the work into blocks or threads is listed, since the
// split shows in the rows. Measured on both lines:
//
//   - an INSERT ... SELECT of rowNumberInBlock() over numbers(10) stores 0 to
//     9 at the default and 0, 1, 2, 0, ... under max_block_size = 3, and one
//     of rowNumberInBlock() and blockSize() from a table of four parts stores
//     other values under max_threads = 1 than under 16;
//   - on 24.10, INSERT ... SELECT 1 FROM numbers(3000000) into a table with
//     non_replicated_deduplication_window = 1000 keeps 1888047 rows at the
//     default, 1951000 under max_block_size = 1000 and 1951551 under 3, and
//     the same 1888047 under max_threads = 1, 16 and max_insert_threads = 8;
//   - a ReplacingMergeTree table filled from numbers_mt(1000000) keeps the
//     last row of each key after OPTIMIZE FINAL under max_threads = 1, and
//     another row, a different one on each run, under 16.
//
// The server's own default of max_threads follows its processor count, so a
// history that depends on a block's shape can store other rows on another
// server at its defaults too.

// limitKind says which way a limit's value is stricter and what its 0 means.
type limitKind int

const (
	// maximumLiftedByZero is a maximum that 0 lifts: a statement the limit
	// fails at 1 runs at 0.
	maximumLiftedByZero limitKind = iota
	// maximumStrictestAtZero is a maximum that 0 sets as strictly as it can be
	// set: a statement the limit fails at 1 fails at 0 too.
	maximumStrictestAtZero
	// minimumLiftedByZero is a minimum that 0 lifts.
	minimumLiftedByZero
)

// limit is a setting whose breach fails the statement while its overflow mode
// stays throw, the server's default ([overflowModeSettings]).
type limit struct {
	name string
	kind limitKind
	// cutBy is the overflow mode that a statement sets to break, or any, to
	// keep what it has when the limit is reached and return success, and is
	// empty where none does ([refuseCutStatement]).
	cutBy string
}

// limits are the settings that bound the work, with what their values mean.
// Each value of 0 was measured on 26.11.2.4 and 24.10.4.191, with the
// statement that the setting fails at 1, and the code it fails with, in the
// comment. A failed statement writes no row: measured on both lines, codes
// 158, 396, 159, 62 and 164 leave an INSERT's table empty. A limit is allowed
// only where it adds a bound ([limit.addsABound]), so a URL cannot lift a
// bound the server sets by default: under max_partitions_per_insert_block = 0
// an INSERT of 150 partitions, which fails with code 252 at the default of
// 100, stores them all. Settings that bound only a distributed query, the
// timeouts of a connection, and the bounds whose breach a single server does
// not reach in a measurement are not listed, so their meaning is not guessed.
//
// A limit that also decides how a statement runs is not listed either, since
// a history stores other rows under it than under the server's default.
// Measured on both lines:
//
//   - max_memory_usage_for_user is the user memory the
//     max_bytes_ratio_before_external_* settings of 26.11 take their share of.
//     An INSERT ... SELECT of groupArray, any and anyLast over 200000 keys of
//     6000000 rows spills 4 parts under 150000000 and stores other values than
//     at the default, the same on each run; 24.10 fails it with code 241.
//     max_memory_usage feeds no ratio: from 200000000 to 1000000000 the
//     INSERT spills nothing and stores the default's values, and below that
//     it fails with code 241.
//   - max_rows_in_join and max_bytes_in_join move a JOIN whose statement
//     sets join_algorithm to auto, partial_merge or grace_hash to the disk on
//     24.10 and return success instead of code 191, and on 26.11 one that
//     sets partial_merge.
//   - max_rows_to_group_by turns off the top-K heap of 26.11 for GROUP BY ...
//     LIMIT without ORDER BY: an INSERT of SELECT k, count() ... GROUP BY k
//     LIMIT 3 stores the keys 0, 1 and 2 at the default and 73035, 88975 and
//     93014 under 1000000.
//
// The limits on a set, a DISTINCT, a sort and a GROUP BY fail a statement that
// sets its max_bytes_before_external_* setting to 1 as they fail one that does
// not, on 26.11, and 24.10 does not know the settings for a set and a
// DISTINCT (code 115). A statement that sets a limit's overflow mode to break
// cuts its own result under the limit, which [refuseCutStatement] refuses.
var limits = []limit{
	// The server's default is 0, no limit, so any other value adds one. At 1,
	// or at the value named, each fails the statement named, and at 0 the
	// statement runs. Measured on both lines, a statement that sets the
	// overflow mode named to break stores 65409 of 1000000 rows under
	// max_rows_to_read = 5, 65409 of 100000 under max_bytes_to_read = 1000 and
	// max_rows_to_sort = 10, none of 3000 rows of sleepEachRow under
	// max_execution_time = 1, and on 24.10 none of 1000 under
	// max_rows_in_distinct = 10, where it stores every row without the limit.
	// The result limits cut nothing a history stores: under max_result_rows =
	// 10, and under max_result_bytes = 1000, an INSERT ... SELECT of 100000
	// rows, one from a subquery, a CTE, a JOIN or an IN, a CREATE ... AS
	// SELECT and an INSERT that feeds a materialized view store every row
	// with result_overflow_mode at throw and at break, so no mode is named.
	{"max_memory_usage", maximumLiftedByZero, ""},                            // groupArray of 3000000 numbers, code 241
	{"max_rows_to_read", maximumLiftedByZero, "read_overflow_mode"},          // count() over numbers(1000), code 158
	{"max_bytes_to_read", maximumLiftedByZero, "read_overflow_mode"},         // count() over numbers(1000), code 307
	{"max_rows_to_sort", maximumLiftedByZero, "sort_overflow_mode"},          // ORDER BY of 1000 rows, code 396
	{"max_bytes_to_sort", maximumLiftedByZero, "sort_overflow_mode"},         // ORDER BY of 1000 rows, code 396
	{"max_result_rows", maximumLiftedByZero, ""},                             // SELECT of 100000 rows, code 396
	{"max_result_bytes", maximumLiftedByZero, ""},                            // SELECT of 100000 rows, code 396
	{"max_rows_in_distinct", maximumLiftedByZero, "distinct_overflow_mode"},  // DISTINCT of 1000 rows, code 191
	{"max_bytes_in_distinct", maximumLiftedByZero, "distinct_overflow_mode"}, // DISTINCT of 1000 rows, code 191
	{"max_rows_in_set", maximumLiftedByZero, "set_overflow_mode"},            // IN over 10 rows, code 191
	{"max_bytes_in_set", maximumLiftedByZero, "set_overflow_mode"},           // IN over 10 rows, code 191
	{"max_columns_to_read", maximumLiftedByZero, ""},                         // SELECT of 2 columns, code 161
	{"max_temporary_columns", maximumLiftedByZero, ""},                       // SELECT of 3 expressions, code 165
	{"max_temporary_non_const_columns", maximumLiftedByZero, ""},             // SELECT of 3 expressions, code 166
	{"max_execution_time", maximumLiftedByZero, "timeout_overflow_mode"},     // 3 s of sleepEachRow, code 159
	{"max_estimated_execution_time", maximumLiftedByZero, ""},                // 4 s of sleepEachRow estimated after 1 s, code 160
	{"max_concurrent_queries_for_user", maximumLiftedByZero, ""},             // SELECT 1 while the user runs another query, code 202
	{"readonly", maximumLiftedByZero, ""},                                    // INSERT, code 164 at 1, 2 and 3
	// The speed minimums have one reader, the check that runs once
	// timeout_before_checking_execution_speed has passed, and a value of 1
	// lifts nothing it also decides: measured on both lines, the INSERT that
	// max_estimated_execution_time fails below fails at 1 as at the default.
	{"min_execution_speed", minimumLiftedByZero, ""},       // 4 s of sleepEachRow at 1e12 rows per second, code 160
	{"min_execution_speed_bytes", minimumLiftedByZero, ""}, // 4 s of sleepEachRow at 1e15 bytes per second, code 160
	// The server's default is a bound, and 0 lifts it: at 0 a statement over
	// the default runs.
	{"max_partitions_per_insert_block", maximumLiftedByZero, ""}, // default 100; INSERT of 150 partitions, code 252 at 1 and 100
	{"max_query_size", maximumLiftedByZero, ""},                  // default 262144; a 300000-byte SELECT, code 62 at the default
	{"max_ast_elements", maximumLiftedByZero, ""},                // default 50000; an array of 60000 literals, code 168 at the default
	{"max_subquery_depth", maximumLiftedByZero, ""},              // default 100; 110 nested subqueries, code 162 at the default
	// max_ast_depth and max_parser_depth each refuse 1100 nested calls at
	// their default of 1000 with code 167; at 0 both, the statement passes
	// them and stops at the server's stack limit (code 306). At 1 each fails
	// 5 nested sums, with codes 167 and 306.
	{"max_ast_depth", maximumLiftedByZero, ""},
	{"max_parser_depth", maximumLiftedByZero, ""},
	// Default 1000000; at 1 a SELECT the parser backtracks in fails with code
	// 718, and at 0 it runs. A statement past the default was not measured,
	// and a value above 0 is allowed only up to the default, so 0 is refused
	// whether it lifts the limit or not.
	{"max_parser_backtracks", maximumLiftedByZero, ""},
	// Default 50000000000 bytes; at 1 a DROP of a table or partition of 1000
	// rows fails with code 359, and at 0 it runs.
	{"max_table_size_to_drop", maximumLiftedByZero, ""},
	{"max_partition_size_to_drop", maximumLiftedByZero, ""},
	// Default 10 seconds, the delay before two checks that read it
	// differently: at 0 the speed minimums run from the start of a statement,
	// and max_estimated_execution_time does not run at all. Measured on both
	// lines, an INSERT of 1500000 rows under sleepEachRow and
	// max_estimated_execution_time = 12 fails with code 160 and stores no row
	// at the default, at 1, at 0.5 and at 0.000001, and stores every row at 0.
	// The server stores a value under a microsecond as 0.
	{"timeout_before_checking_execution_speed", maximumLiftedByZero, ""},
	// Default 500000, and 0 is the strictest value: at 0 SELECT 1 fails with
	// code 36 ("Maximum: 0"). Measured on both lines, every statement that
	// expands past the default fails at 0 too: a SELECT, an INSERT ... SELECT,
	// a CREATE VIEW and an ALTER TABLE ... UPDATE of 1000000 nodes. What runs at
	// 0 expands no tree, such as INSERT ... VALUES and DROP, and no other
	// setting's description names this one on either line.
	{"max_expanded_ast_elements", maximumStrictestAtZero, ""},
}

// addsABound reports whether value, the session's value of l, bounds the work
// at least as strictly as defaultValue, the server's default: a value that is
// a bound where the default is none, and a bound no looser than the default
// where the default is one. A value or a default that does not read as a
// number adds no bound, and neither does a negative one.
func (l limit) addsABound(value, defaultValue string) bool {
	given, valueIsNumber := new(big.Rat).SetString(value)
	server, defaultIsNumber := new(big.Rat).SetString(defaultValue)
	if !valueIsNumber || !defaultIsNumber || given.Sign() < 0 {
		return false
	}
	switch l.kind {
	case maximumStrictestAtZero:
		return given.Cmp(server) <= 0
	case minimumLiftedByZero:
		return given.Sign() > 0 && (server.Sign() <= 0 || given.Cmp(server) >= 0)
	default:
		return given.Sign() > 0 && (server.Sign() <= 0 || given.Cmp(server) <= 0)
	}
}

// cutModes are the overflow modes that cut the limits settings sets away
// from the server's default ([limit.cutBy]), each with the names of those
// limits.
func cutModes(settings []changedSetting) map[string][]string {
	modes := make(map[string][]string)
	for _, setting := range settings {
		at := slices.IndexFunc(limits, func(l limit) bool { return l.name == setting.name })
		if at >= 0 && limits[at].cutBy != "" && setting.value != setting.defaultValue {
			modes[limits[at].cutBy] = append(modes[limits[at].cutBy], setting.name)
		}
	}
	return modes
}

// profileSetting is the name a SET or a SETTINGS switches the settings
// profile with. system.settings does not list it, and the profile can set any
// overflow mode: measured on both lines, SET profile to a profile that sets
// read_overflow_mode to break, under max_rows_to_read = 5, stores 65409 of
// 1000000 rows of the INSERT ... SELECT that follows. A role carries settings
// too, which SET ROLE does not apply to the session, and compatibility leaves
// every overflow mode at throw.
const profileSetting = "profile"

// IsLimit reports whether name is a setting the dev session may set as a
// bound of the work ([limits]).
func IsLimit(name string) bool {
	return slices.ContainsFunc(limits, func(l limit) bool { return l.name == name })
}

// refuseCutStatement refuses a statement whose SET or SETTINGS sets an
// overflow mode of modes to anything but throw, or switches the settings
// profile ([profileSetting]), on every run, a run that trusts its SQL
// included: the session bounds a limit that mode cuts, so the statement stops
// at the session's bound and keeps what it has, where production runs it under
// the server's default and stores every row. A statement that also sets the
// limit itself is refused too, since the refusal reads the mode alone.
func refuseCutStatement(tokens []lexer.Token, modes map[string][]string) error {
	if len(modes) == 0 {
		return nil
	}
	tokens = sqlTokens(tokens)
	for _, list := range settingsLists(tokens) {
		for _, assignment := range list.assignments {
			name := strings.ToLower(assignment.name)
			if name == profileSetting {
				return &replay.Refusal{
					Dialect:   platform.ClickHouse,
					Operation: name + " setting",
					Reason: "the dev session bounds " + strings.Join(boundedLimits(modes), ", ") + ", and a settings " +
						"profile can set their overflow mode to break, so the statement can stop at that bound and keep " +
						"what it has, where production runs it under the server's default and keeps every row",
					Remedy: "leave the profile out of the migration, or remove the limits from the dev URL or from the " +
						"settings profile of the connection's user",
				}
			}
			bounded, ok := modes[name]
			if !ok || !overflowModeOtherThanThrow(tokens, assignment, name) {
				continue
			}
			return &replay.Refusal{
				Dialect:   platform.ClickHouse,
				Operation: name + " setting",
				Reason: "the dev session bounds " + strings.Join(bounded, ", ") + ", so the statement stops at that " +
					"bound and keeps what it has, where production runs it under the server's default and keeps every row",
				Remedy: "leave the overflow mode out of the statement, also where the statement sets the limit itself, " +
					"or remove the limit from the dev URL or from the settings profile of the connection's user",
			}
		}
	}
	return nil
}

// boundedLimits are the limits of modes, in the order of [limits].
func boundedLimits(modes map[string][]string) []string {
	var bounded []string
	for _, l := range limits {
		if slices.Contains(modes[l.cutBy], l.name) {
			bounded = append(bounded, l.name)
		}
	}
	return bounded
}

// overflowModeSettings are allowed only as throw, the server's default. Any
// other mode turns the breach of a limit into a cut result: measured on both
// lines, max_rows_to_read = 5 with read_overflow_mode = 'break' stores 165309
// of an INSERT ... SELECT's 1000000 rows on 26.11 and 65409 on 24.10, and
// returns success.
var overflowModeSettings = []string{
	"read_overflow_mode", "read_overflow_mode_leaf", "group_by_overflow_mode", "sort_overflow_mode",
	"result_overflow_mode", "distinct_overflow_mode", "transfer_overflow_mode", "join_overflow_mode",
	"set_overflow_mode", "timeout_overflow_mode", "timeout_overflow_mode_leaf",
}

// transportSettings choose how the server compresses what it sends and how
// fast it sends it, and are allowed at any value. Measured on both lines,
// network_compression_method = 'zstd' returns the same sum, and
// max_network_bandwidth = 1 runs a SELECT of 1000 rows.
var transportSettings = []string{
	"network_compression_method", "network_zstd_compression_level", "enable_http_compression",
	"http_zlib_compression_level", "max_network_bandwidth", "max_network_bandwidth_for_user",
}

// reportingSettings choose what the server logs, traces and profiles about
// the work and what it sends the client about it, and are allowed at any
// value. Measured on both lines, log_comment = 'bj-fam' with send_logs_level
// = 'trace' runs the query, sends its log, and system.query_log holds the
// comment.
var reportingSettings = []string{
	"log_comment", "log_queries", "log_queries_min_type", "log_queries_min_query_duration_ms",
	"log_queries_cut_to_length", "log_queries_probability", "log_query_threads", "log_query_views",
	"log_query_settings", "log_profile_events", "log_processors_profiles", "log_formatted_queries",
	"send_logs_level", "send_logs_source_regexp", "send_progress_in_http_headers",
	"http_headers_progress_interval_ms", "send_profile_events", "calculate_text_stack_trace",
	"opentelemetry_start_trace_probability", "opentelemetry_trace_processors",
	"query_profiler_real_time_period_ns", "query_profiler_cpu_time_period_ns",
	"memory_profiler_step", "memory_profiler_sample_probability",
}

// databaseSetting selects the session's database, and is allowed where it
// names the database the dev URL selects.
const databaseSetting = "database"

// connectionSetting is a setting a plain Ptah dev connection carries, with
// its value there and what sets it, as the ClickHouse page prints it.
type connectionSetting struct {
	name, value, reason string
}

// connectionSettings are the settings a plain Ptah dev connection carries
// besides [databaseSetting]. Ptah's connector passes the URL to clickhouse-go
// and sets none of its own. Measured over clickhouse-go with no query string,
// 24.10 changes nothing and 26.11 changes database and the first setting
// here. The second is set by the default profile of the server with Keeper
// that the integration suite runs. The other value of each is the server's
// default, which changes nothing.
var connectionSettings = []connectionSetting{
	{
		name: "enable_producing_buckets_out_of_order_in_aggregation", value: "0",
		reason: "the server sets it for the driver's connection on 26.11, and 24.10 changes nothing",
	},
	{
		name: "database_replicated_allow_only_replicated_engine", value: "1",
		reason: "a default profile may set it, and it refuses a table engine that is not replicated in a " +
			"`Replicated` database",
	},
}

// sessionSettingAllowed reports a setting the session changes that only
// bounds or reports the work, under scope: one of [limits] where it adds a
// bound, an overflow mode set to throw, one of [transportSettings] and
// [reportingSettings] at any value, one of [connectionSettings] at its value,
// and [databaseSetting] where it names the database the dev URL selects.
func sessionSettingAllowed(setting changedSetting, scope replay.Scope) bool {
	if at := slices.IndexFunc(connectionSettings, func(s connectionSetting) bool { return s.name == setting.name }); at >= 0 {
		return setting.value == connectionSettings[at].value
	}
	if at := slices.IndexFunc(limits, func(l limit) bool { return l.name == setting.name }); at >= 0 {
		return limits[at].addsABound(setting.value, setting.defaultValue)
	}
	switch {
	case setting.name == databaseSetting:
		return setting.value == scope.Database
	case slices.Contains(overflowModeSettings, setting.name):
		return setting.value == "throw"
	default:
		return slices.Contains(transportSettings, setting.name) || slices.Contains(reportingSettings, setting.name)
	}
}

// WriteSessionSettingsMarkdown writes the settings a ClickHouse dev
// connection may change from the server's default, by family and with the
// values each family allows, as the Markdown list the ClickHouse page carries.
func WriteSessionSettingsMarkdown(w io.Writer) error {
	var b strings.Builder
	limitsOf := func(kind limitKind) []string {
		var names []string
		for _, l := range limits {
			if l.kind == kind {
				names = append(names, l.name)
			}
		}
		return names
	}
	family := func(lead string, names []string) {
		quoted := make([]string, len(names))
		for i, name := range names {
			quoted[i] = "`" + name + "`"
		}
		fmt.Fprintf(&b, "- %s: %s.\n", lead, strings.Join(quoted, ", "))
	}
	family("**Maximums that `0` lifts**, allowed above `0`, and no higher than the server's default where "+
		"the default is a bound", limitsOf(maximumLiftedByZero))
	family("**Maximums strictest at `0`**, allowed from `0` up to the server's default",
		limitsOf(maximumStrictestAtZero))
	family("**Minimums that `0` lifts**, allowed above `0`, and no lower than the server's default where "+
		"the default is a bound", limitsOf(minimumLiftedByZero))
	family("**Overflow modes**, allowed as `throw` only", overflowModeSettings)
	family("**Transport**, allowed at any value", transportSettings)
	family("**Reporting**, allowed at any value", reportingSettings)
	_, err := io.WriteString(w, b.String())
	return err
}

// WriteConnectionSettingsMarkdown writes the settings a ClickHouse dev
// connection may change from the server's default outside the families of
// [WriteSessionSettingsMarkdown]: the database the URL selects, and what a
// plain connection carries, with the value allowed and what sets it.
func WriteConnectionSettingsMarkdown(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "- **`%s`**, where it names the database the URL selects.\n", databaseSetting)
	for _, setting := range connectionSettings {
		fmt.Fprintf(&b, "- **`%s`** at `%s`: %s.\n", setting.name, setting.value, setting.reason)
	}
	_, err := io.WriteString(w, b.String())
	return err
}
