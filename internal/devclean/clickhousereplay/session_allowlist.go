package clickhousereplay

import (
	"fmt"
	"io"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/clickhouselimits"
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

// cutModes are the overflow modes that cut the limits settings sets away
// from the server's default ([clickhouselimits.Limit.CutBy]), each with the
// names of those limits.
func cutModes(settings []changedSetting) map[string][]string {
	modes := make(map[string][]string)
	for _, setting := range settings {
		l, ok := clickhouselimits.Lookup(setting.name)
		if ok && l.CutBy != "" && setting.value != setting.defaultValue {
			modes[l.CutBy] = append(modes[l.CutBy], setting.name)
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

// boundedLimits are the limits of modes, in the order of
// [clickhouselimits.All].
func boundedLimits(modes map[string][]string) []string {
	var bounded []string
	for _, l := range clickhouselimits.All() {
		if slices.Contains(modes[l.CutBy], l.Name) {
			bounded = append(bounded, l.Name)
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
// bounds or reports the work, under scope: an allowed limit of
// [clickhouselimits] where it adds a bound, an overflow mode set to throw, one of [transportSettings] and
// [reportingSettings] at any value, one of [connectionSettings] at its value,
// and [databaseSetting] where it names the database the dev URL selects.
func sessionSettingAllowed(setting changedSetting, scope replay.Scope) bool {
	if at := slices.IndexFunc(connectionSettings, func(s connectionSetting) bool { return s.name == setting.name }); at >= 0 {
		return setting.value == connectionSettings[at].value
	}
	if l, ok := clickhouselimits.Lookup(setting.name); ok {
		return l.AddsABound(setting.value, setting.defaultValue)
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
// The limits come from [clickhouselimits], the allowed ones by kind.
func WriteSessionSettingsMarkdown(w io.Writer) error {
	var b strings.Builder
	limitsOf := func(kind clickhouselimits.Kind) []string {
		var names []string
		for _, l := range clickhouselimits.All() {
			if l.Kind == kind {
				names = append(names, l.Name)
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
		"the default is a bound", limitsOf(clickhouselimits.MaximumLiftedByZero))
	family("**Maximums strictest at `0`**, allowed from `0` up to the server's default",
		limitsOf(clickhouselimits.MaximumStrictestAtZero))
	family("**Minimums that `0` lifts**, allowed above `0`, and no lower than the server's default where "+
		"the default is a bound", limitsOf(clickhouselimits.MinimumLiftedByZero))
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
