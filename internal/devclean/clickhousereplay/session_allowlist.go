package clickhousereplay

import (
	"slices"

	"ptah.run/internal/devclean/replay"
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

// limitSettings are limits whose breach fails the statement while its
// overflow mode stays throw, the server's default: a limit the statement does
// not reach changes nothing. Measured on both lines, max_rows_to_read = 5
// fails an INSERT ... SELECT of 10 rows with code 158, max_result_rows = 1
// fails a SELECT with code 396, max_execution_time = 1 fails a slow INSERT
// with code 159, max_query_size = 10 fails it with code 62, readonly = 1
// fails a write with code 164, and max_memory_usage = 1000 fails an INSERT
// with code 241 on 24.10, while 26.11 inserts every row under it. No row is
// written by a statement a limit fails, and max_rows_to_read = 1000000
// stores the same 10 rows as no limit. An overflow mode is allowed only as
// throw ([overflowModeSettings]).
var limitSettings = []string{
	"max_memory_usage", "max_memory_usage_for_user",
	"max_rows_to_read", "max_bytes_to_read", "max_rows_to_read_leaf", "max_bytes_to_read_leaf",
	"max_rows_to_group_by", "max_rows_to_sort", "max_bytes_to_sort",
	"max_result_rows", "max_result_bytes",
	"max_rows_in_distinct", "max_bytes_in_distinct",
	"max_rows_to_transfer", "max_bytes_to_transfer",
	"max_rows_in_join", "max_bytes_in_join",
	"max_rows_in_set", "max_bytes_in_set",
	"max_columns_to_read", "max_temporary_columns", "max_temporary_non_const_columns",
	"max_subquery_depth", "max_pipeline_depth", "max_ast_depth", "max_ast_elements", "max_expanded_ast_elements",
	"max_query_size", "max_parser_depth", "max_parser_backtracks",
	"max_partitions_per_insert_block", "max_partitions_to_read",
	"max_concurrent_queries_for_user",
	"max_temporary_data_on_disk_size_for_query", "max_temporary_data_on_disk_size_for_user",
	"max_network_bytes",
	"max_execution_time", "max_execution_time_leaf", "max_estimated_execution_time",
	"min_execution_speed", "min_execution_speed_bytes", "timeout_before_checking_execution_speed",
	"max_table_size_to_drop", "max_partition_size_to_drop",
	"readonly",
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

// timeoutAndThreadSettings bound how long the server waits and how many
// threads and rows at a time it works with. A timeout fails the statement it
// runs out on; the others change how the work is split, not what it does.
// Measured on both lines, sum(number) over numbers(1000000) is the same under
// max_threads and max_insert_threads of 1 and 16 and under max_block_size =
// 7, and on 26.11 with Keeper a ReplicatedMergeTree table keeps every one of
// 200 identical rows written under max_block_size = 10 or max_insert_threads
// = 8. A timeout that turns waiting off, such as distributed_ddl_task_timeout
// = 0, is not one of them.
var timeoutAndThreadSettings = []string{
	"connect_timeout", "connect_timeout_with_failover_ms", "connect_timeout_with_failover_secure_ms",
	"receive_timeout", "send_timeout", "tcp_keep_alive_timeout", "hedged_connection_timeout_ms",
	"receive_data_timeout_ms", "handshake_timeout_ms", "idle_connection_timeout", "lock_acquire_timeout",
	"queue_max_wait_ms", "http_connection_timeout", "http_send_timeout", "http_receive_timeout",
	"max_threads", "max_insert_threads", "max_final_threads", "max_parsing_threads", "max_download_threads",
	"max_distributed_connections", "max_block_size", "priority",
}

// transportSettings choose how the server compresses what it sends and how
// fast it sends it. Measured on both lines, network_compression_method =
// 'zstd' returns the same sum.
var transportSettings = []string{
	"network_compression_method", "network_zstd_compression_level", "enable_http_compression",
	"http_zlib_compression_level", "max_network_bandwidth", "max_network_bandwidth_for_user",
}

// reportingSettings choose what the server logs, traces and profiles about
// the work and what it sends the client about it. Measured on both lines,
// log_comment = 'bj-fam' with send_logs_level = 'trace' runs the query, sends
// its log, and system.query_log holds the comment.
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

// connectionSettings are the settings, with their values, that a plain Ptah
// dev connection carries. Ptah's connector passes the URL to clickhouse-go
// and sets none of its own. Measured over clickhouse-go with no query string,
// 24.10 changes nothing, and 26.11 changes database and
// enable_producing_buckets_out_of_order_in_aggregation to 0, which the server
// sets for the driver's connection.
// database_replicated_allow_only_replicated_engine = 1 is the default profile
// of the server with Keeper that the integration suite runs, which refuses a
// table engine that is not replicated in a Replicated database. The other
// value of each is the server's default, which changes nothing. database is
// allowed where it names the database the dev URL selects
// ([sessionSettingAllowed]).
var connectionSettings = map[string]string{
	"enable_producing_buckets_out_of_order_in_aggregation": "0",
	"database_replicated_allow_only_replicated_engine":     "1",
}

// boundingSettings are the settings allowed with any value.
var boundingSettings = slices.Concat(limitSettings, timeoutAndThreadSettings, transportSettings, reportingSettings)

// sessionSettingAllowed reports a setting the session changes that only
// bounds or reports the work, under scope: one of [boundingSettings], an
// overflow mode set to throw, a value of [connectionSettings], and database
// where it names the database the dev URL selects.
func sessionSettingAllowed(setting changedSetting, scope replay.Scope) bool {
	if value, ok := connectionSettings[setting.name]; ok {
		return setting.value == value
	}
	switch {
	case setting.name == "database":
		return setting.value == scope.Database
	case slices.Contains(overflowModeSettings, setting.name):
		return setting.value == "throw"
	default:
		return slices.Contains(boundingSettings, setting.name)
	}
}
