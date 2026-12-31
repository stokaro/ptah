package clickhousereplay_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"

	"ptah.run/core/dataext"
	"ptah.run/core/platform"
	"ptah.run/internal/chviewstorage"
	"ptah.run/internal/clickhouselimits"
	"ptah.run/internal/devclean/replay"
)

// validateSession asks the ClickHouse guard about server under scope.
func validateSession(c *qt.C, server replay.Session, scope replay.Scope) error {
	c.Helper()
	reader, ok := clickHouseGuard(c).(replay.SessionGuard)
	c.Assert(ok, qt.IsTrue)
	guard, err := reader.ValidateSession(c.Context(), server, scope)
	c.Assert(guard == nil, qt.Equals, err != nil)
	return err
}

// sessionRefusal is the pattern of the refusal of a session that changes
// the settings listed, as the refusal names them.
func sessionRefusal(listed string) string {
	return `the dev session changes settings from the server's defaults, which the dev URL's query string or a ` +
		`settings profile of the connection's user sets, not the history, and the clickhouse replay guard runs a ` +
		`history only under the server's defaults, apart from settings that bound or report the work: ` + listed +
		`; remove each from the URL, or give the dev connection a user whose settings profile leaves it at the ` +
		`server's default; a history that needs one sets it with SET or SETTINGS`
}

// A session that changes a setting that does more than bound or report the
// work is refused before any statement is read, on every run, a run that
// trusts its SQL included: the dev URL's query string or a settings profile
// sets it, not the history. The rows hold a setting of each family that
// changes what a history does, the settings a SET of which is refused, and
// the allowed names with a value outside what they allow.
func TestSessionGuardValidateSession_FailurePathChangedSetting(t *testing.T) {
	tests := []struct {
		name    string
		changed [][4]string
		filters string
		listed  string
	}{
		{name: "a Nested column kept", changed: [][4]string{{"flatten_nested", "0", "1", "Bool"}}, listed: `flatten_nested = "0"`},
		{name: "a join's columns made Nullable", changed: [][4]string{{"join_use_nulls", "1", "0", "Bool"}}, listed: `join_use_nulls = "1"`},
		{name: "inferred columns not Nullable", changed: [][4]string{{"schema_inference_make_columns_nullable", "0", "3", "UInt64Auto"}}, listed: `schema_inference_make_columns_nullable = "0"`},
		{name: "a CAST that keeps Nullable", changed: [][4]string{{"cast_keep_nullable", "1", "0", "Bool"}}, listed: `cast_keep_nullable = "1"`},
		{name: "aggregates of nothing as NULL", changed: [][4]string{{"aggregate_functions_null_for_empty", "1", "0", "Bool"}}, listed: `aggregate_functions_null_for_empty = "1"`},
		{name: "a default table engine", changed: [][4]string{{"default_table_engine", "Log", "MergeTree", "DefaultTableEngine"}}, listed: `default_table_engine = "Log"`},
		{name: "invalid typed JSON paths skipped", changed: [][4]string{{"type_json_skip_invalid_typed_paths", "1", "0", "Bool"}}, listed: `type_json_skip_invalid_typed_paths = "1"`},
		{name: "materialized columns written", changed: [][4]string{{"insert_allow_materialized_columns", "1", "0", "Bool"}}, listed: `insert_allow_materialized_columns = "1"`},
		{name: "a date and time input format", changed: [][4]string{{"date_time_input_format", "best_effort", "basic", "DateTimeInputFormat"}}, listed: `date_time_input_format = "best_effort"`},
		{name: "a session time zone", changed: [][4]string{{"session_timezone", "America/New_York", "", "Timezone"}}, listed: `session_timezone \(value withheld\)`},
		{name: "a suspicious type allowed", changed: [][4]string{{"allow_suspicious_low_cardinality_types", "1", "0", "Bool"}}, listed: `allow_suspicious_low_cardinality_types = "1"`},
		{name: "an experimental type allowed", changed: [][4]string{{"allow_experimental_json_type", "1", "0", "Bool"}}, listed: `allow_experimental_json_type = "1"`},
		{name: "a deprecated syntax allowed", changed: [][4]string{{"allow_deprecated_syntax_for_merge_tree", "1", "0", "Bool"}}, listed: `allow_deprecated_syntax_for_merge_tree = "1"`},
		{name: "omitted fields not defaulted", changed: [][4]string{{"input_format_defaults_for_omitted_fields", "0", "1", "Bool"}}, listed: `input_format_defaults_for_omitted_fields = "0"`},
		{name: "no merge on insert", changed: [][4]string{{"optimize_on_insert", "0", "1", "Bool"}}, listed: `optimize_on_insert = "0"`},
		{name: "NULL matched by IN", changed: [][4]string{{"transform_null_in", "1", "0", "Bool"}}, listed: `transform_null_in = "1"`},
		{name: "an async insert that does not wait", changed: [][4]string{{"wait_for_async_insert", "0", "1", "Bool"}}, listed: `wait_for_async_insert = "0"`},
		{name: "rows dropped as errors", changed: [][4]string{{"input_format_allow_errors_num", "100", "0", "UInt64"}}, listed: `input_format_allow_errors_num = "100"`},
		{name: "an ALTER that does not wait", changed: [][4]string{{"alter_sync", "0", "1", "UInt64"}}, listed: `alter_sync = "0"`},
		{name: "a format override", changed: [][4]string{{"input_format", "Values", "", "String"}}, listed: `input_format \(value withheld\)`},
		{name: "a grammar setting", changed: [][4]string{{"allow_settings_after_format_in_insert", "1", "0", "Bool"}}, listed: `allow_settings_after_format_in_insert = "1"`},
		{name: "a dialect", changed: [][4]string{{"dialect", "kusto", "clickhouse", "Dialect"}}, listed: `dialect = "kusto"`},
		{name: "a result filter", changed: [][4]string{{"additional_result_filter", "1", "", "String"}}, listed: `additional_result_filter \(value withheld\)`},
		{name: "table filters that hide the changed settings", filters: "{'system.settings':'NOT changed'}", listed: `additional_table_filters \(value withheld\)`},
		{name: "an overflow mode that breaks", changed: [][4]string{{"result_overflow_mode", "break", "throw", "OverflowMode"}}, listed: `result_overflow_mode = "break"`},
		{name: "a database other than the URL's", changed: [][4]string{{"database", "prod", "", "String"}}, listed: `database \(value withheld\)`},
		{name: "limit, whose value the read does not see", changed: [][4]string{{"limit", "0", "0", "Double"}}, listed: `limit \(the server lists it and hides its value from this read\)`},
		{name: "offset, whose value the read does not see", changed: [][4]string{{"offset", "0", "0", "Double"}}, listed: `offset \(the server lists it and hides its value from this read\)`},
		{name: "page, whose value the read does not see", changed: [][4]string{{"page", "0", "0", "Double"}}, listed: `page \(the server lists it and hides its value from this read\)`},
		{
			name: "limit, beside what 26.11 lists for its read",
			changed: [][4]string{
				{"extremes", "0", "0", "Bool"}, {"max_result_rows", "0", "0", "UInt64"}, {"max_result_bytes", "0", "0", "UInt64"}, {"limit", "0", "0", "Double"}, {"offset", "0", "0", "Double"},
				{"database", "ptah_dev", "", "String"}, {"enable_producing_buckets_out_of_order_in_aggregation", "0", "1", "Bool"},
			},
			listed: `limit \(the server lists it and hides its value from this read\), offset \(the server lists it and hides its value from this read\)`,
		},
		{name: "extremes on", changed: [][4]string{{"extremes", "1", "0", "Bool"}, {"limit", "0", "0", "Double"}}, listed: `extremes = "1", limit \(.*\)`},
		{name: "an enumeration value with a quote and a line break", changed: [][4]string{{"dialect", "a'b\nc", "clickhouse", "Dialect"}}, listed: `dialect = "a'b\\nc"`},
		{
			name:    "a URL with a user and a password",
			changed: [][4]string{{"format_avro_schema_registry_url", "http://reguser:S3cretValue@127.0.0.1:9/", "", "URI"}},
			listed:  `format_avro_schema_registry_url \(value withheld\)`,
		},
		{name: "a long string", changed: [][4]string{{"format_schema", strings.Repeat("x", 6000), "", "String"}}, listed: `format_schema \(value withheld\)`},
		{name: "a string the server types Char", changed: [][4]string{{"format_csv_delimiter", ";", ",", "Char"}}, listed: `format_csv_delimiter \(value withheld\)`},
		{name: "a type the guard does not know", changed: [][4]string{{"some_new_setting", "x", "y", "SomeNewType"}}, listed: `some_new_setting \(value withheld\)`},
		{
			name:    "a long enumeration value, cut",
			changed: [][4]string{{"join_algorithm", "direct,hash,parallel_hash,full_sorting_merge,grace_hash,partial_merge,prefer_partial_merge", "direct,hash,ie_join", "JoinAlgorithm"}},
			listed:  `join_algorithm = "direct,hash,parallel_hash,full_sorting_merge,grace_hash,partial_"\.\.\.`,
		},
		{name: "a number", changed: [][4]string{{"alter_sync", "0", "1", "UInt64"}}, listed: `alter_sync = "0"`},
		{name: "a setting that sets the threads", changed: [][4]string{{"max_threads", "2", "auto(18)", "MaxThreads"}}, listed: `max_threads = "2"`},
		{name: "a setting that sets the insert threads", changed: [][4]string{{"max_insert_threads", "8", "auto(18)", "MaxThreads"}}, listed: `max_insert_threads = "8"`},
		{name: "a setting that sets the block size", changed: [][4]string{{"max_block_size", "3", "65409", "NonZeroUInt64"}}, listed: `max_block_size = "3"`},
		{name: "a setting that sets the insert block size", changed: [][4]string{{"max_insert_block_size", "1000", "1048449", "NonZeroUInt64"}}, listed: `max_insert_block_size = "1000"`},
		{name: "a connection timeout", changed: [][4]string{{"receive_timeout", "600", "300", "Seconds"}}, listed: `receive_timeout = "600"`},
		{name: "a priority", changed: [][4]string{{"priority", "1", "0", "UInt64"}}, listed: `priority = "1"`},
		{name: "a user memory limit, which moves the spill thresholds", changed: [][4]string{{"max_memory_usage_for_user", "150000000", "0", "UInt64"}}, listed: `max_memory_usage_for_user = "150000000"`},
		{name: "a join row limit, which moves a join to the disk", changed: [][4]string{{"max_rows_in_join", "10", "0", "UInt64"}}, listed: `max_rows_in_join = "10"`},
		{name: "a join byte limit, which moves a join to the disk", changed: [][4]string{{"max_bytes_in_join", "1000", "0", "UInt64"}}, listed: `max_bytes_in_join = "1000"`},
		{name: "a group limit, which turns off the top-K heap", changed: [][4]string{{"max_rows_to_group_by", "1000000", "0", "UInt64"}}, listed: `max_rows_to_group_by = "1000000"`},
		{name: "a result row limit, which bounds only Ptah's reads", changed: [][4]string{{"max_result_rows", "10", "0", "UInt64"}}, listed: `max_result_rows = "10"`},
		{name: "a result byte limit, which bounds only Ptah's reads", changed: [][4]string{{"max_result_bytes", "1000", "0", "UInt64"}}, listed: `max_result_bytes = "1000"`},
		{name: "a sort row limit, which Ptah's reads and cleanup hit", changed: [][4]string{{"max_rows_to_sort", "10", "0", "UInt64"}}, listed: `max_rows_to_sort = "10"`},
		{name: "a sort byte limit, which Ptah's reads and cleanup hit", changed: [][4]string{{"max_bytes_to_sort", "1000", "0", "UInt64"}}, listed: `max_bytes_to_sort = "1000"`},
		{name: "a speed cap, which a statement's time limit turns into a cut", changed: [][4]string{{"max_execution_speed", "200000", "0", "UInt64"}}, listed: `max_execution_speed = "200000"`},
	}
	for _, trusted := range []bool{false, true} {
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s trusted=%t", test.name, trusted), func(t *testing.T) {
				c := qt.New(t)
				server := printingServer{sent: new([]string), changed: test.changed, filters: test.filters}

				err := validateSession(c, server, replay.Scope{Database: "ptah_dev", TrustedSQL: trusted})

				c.Assert(err, qt.ErrorMatches, sessionRefusal(test.listed))
				c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			})
		}
	}
}

// The refusal names every setting the session changes that is not allowed,
// in the order the server lists them, and none of the allowed ones.
func TestSessionGuardValidateSession_FailurePathNamesEverySetting(t *testing.T) {
	c := qt.New(t)
	server := printingServer{sent: new([]string), changed: [][4]string{
		{"database", "ptah_dev", "", "String"}, {"flatten_nested", "0", "1", "Bool"}, {"max_rows_to_read", "1000000", "0", "UInt64"},
		{"session_timezone", "America/New_York", "", "Timezone"}, {"log_comment", "x", "", "String"}, {"limit", "0", "0", "Double"},
	}}

	err := validateSession(c, server, replay.Scope{Database: "ptah_dev", TrustedSQL: true})

	c.Assert(err, qt.ErrorMatches, sessionRefusal(`flatten_nested = "0", session_timezone \(value withheld\), `+
		`limit \(the server lists it and hides its value from this read\)`))
}

// A session that changes only settings that bound or report the work is
// accepted on every run: the limits that add a bound, with their overflow
// modes at throw, the transport and reporting settings, database where it
// names the URL's database, and what a plain connection carries on 26.11 and
// on the integration suite's server with Keeper.
func TestSessionGuardValidateSession_HappyPathChangedSetting(t *testing.T) {
	tests := []struct {
		name    string
		changed [][4]string
		filters string
	}{
		{name: "nothing changed"},
		{
			name: "a settings profile that sets settings to the server's default",
			changed: [][4]string{
				{"join_use_nulls", "0", "0", "Bool"}, {"database_replicated_allow_only_replicated_engine", "0", "0", "Bool"},
				{"session_timezone", "", "", "Timezone"},
			},
		},
		{
			name:    "what 26.11 lists at their defaults for a read under a limit",
			changed: [][4]string{{"extremes", "0", "0", "Bool"}, {"max_result_rows", "0", "0", "UInt64"}, {"max_result_bytes", "0", "0", "UInt64"}},
		},
		{name: "empty table filters", filters: "{}"},
		{
			name:    "what a plain connection changes on 26.11",
			changed: [][4]string{{"database", "ptah_dev", "", "String"}, {"enable_producing_buckets_out_of_order_in_aggregation", "0", "1", "Bool"}},
		},
		{
			name: "what a plain connection changes on the server with Keeper",
			changed: [][4]string{
				{"database", "ptah_dev", "", "String"}, {"database_replicated_allow_only_replicated_engine", "1", "0", "Bool"},
				{"enable_producing_buckets_out_of_order_in_aggregation", "0", "1", "Bool"},
			},
		},
		{
			name: "limits",
			changed: [][4]string{
				{"max_execution_time", "60", "0", "Seconds"}, {"max_memory_usage", "10000000000", "0", "UInt64"}, {"max_rows_to_read", "1000", "0", "UInt64"},
				{"max_query_size", "100000", "262144", "UInt64"}, {"max_partitions_per_insert_block", "50", "100", "UInt64"}, {"readonly", "1", "0", "UInt64"},
			},
		},
		{
			name:    "limits with their overflow modes at throw",
			changed: [][4]string{{"max_rows_in_distinct", "10", "0", "UInt64"}, {"distinct_overflow_mode", "throw", "throw", "OverflowMode"}, {"timeout_overflow_mode", "throw", "throw", "OverflowMode"}},
		},
		{name: "transport", changed: [][4]string{{"network_compression_method", "zstd", "ZSTD", "String"}, {"max_network_bandwidth", "1000000", "0", "UInt64"}}},
		{name: "reporting", changed: [][4]string{{"log_comment", "x", "", "String"}, {"send_logs_level", "trace", "fatal", "LogsLevel"}, {"log_queries", "0", "1", "Bool"}}},
		{
			name:    "the bounded URL the engine test replays",
			changed: [][4]string{{"log_comment", "x", "", "String"}, {"max_execution_time", "60", "0", "Seconds"}, {"max_partitions_per_insert_block", "50", "100", "UInt64"}},
		},
	}
	for _, trusted := range []bool{false, true} {
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s trusted=%t", test.name, trusted), func(t *testing.T) {
				c := qt.New(t)
				server := printingServer{sent: new([]string), changed: test.changed, filters: test.filters}

				err := validateSession(c, server, replay.Scope{Database: "ptah_dev", TrustedSQL: trusted})

				c.Assert(err, qt.IsNil)
			})
		}
	}
}

// changedReadServer is a dev session whose read of the settings it changes
// answers row.
type changedReadServer struct {
	printingServer
	row dataext.Row
}

func (s changedReadServer) QueryRowContext(ctx context.Context, query string, args ...any) dataext.Row {
	if strings.Contains(query, "WHERE changed") {
		return s.row
	}
	return s.printingServer.QueryRowContext(ctx, query, args...)
}

// A read of the changed settings that returns no row is a refusal that names
// the settings that filter every result; offset = 1 and
// additional_result_filter = '0' do that on both lines.
func TestSessionGuardValidateSession_FailurePathNoRow(t *testing.T) {
	c := qt.New(t)
	server := changedReadServer{printingServer: printingServer{sent: new([]string)}, row: answer{err: sql.ErrNoRows}}

	err := validateSession(c, server, replay.Scope{Database: "ptah_dev", TrustedSQL: true})

	c.Assert(err, qt.ErrorMatches, `the dev session returns no row for the clickhouse replay guard's read of system.settings, `+
		`a query that returns one: .* such as offset, page or additional_result_filter; remove it from the URL or the profile`)
	c.Assert(err, qt.ErrorIs, replay.ErrRefused)
}

// A read that fails, or that returns what the guard cannot read, is an error
// rather than a refusal, and a failed read names the settings that make the
// server refuse it.
func TestSessionGuardValidateSession_FailurePathUnreadable(t *testing.T) {
	tests := []struct {
		name    string
		text    string
		err     error
		wantErr string
	}{
		{
			name: "a failed read",
			err:  errors.New("code: 344, message: Support for the Kusto Query Language (KQL) is disabled"),
			wantErr: `read the settings the dev session changes: code: 344, .*; the server refuses or empties every query ` +
				`of a session whose URL query string or settings profile sets dialect to anything but clickhouse, ` +
				`use_query_cache, offset, page or additional_result_filter: remove the setting from the URL or the profile`,
		},
		{
			name: "a read a memory limit stops",
			err:  &clickhousedriver.Exception{Code: 241, Message: "Query memory limit exceeded: would use 1.62 MiB"},
			wantErr: `read the settings the dev session changes: code: 241, .*; max_memory_usage in the URL's query string, ` +
				`in the settings of the connection's user, its roles or its profile or in the server's default stopped the read`,
		},
		{
			name: "a read a result limit stops",
			err:  &clickhousedriver.Exception{Code: 396, Message: "Limit for result exceeded, max bytes: 1.00 B"},
			wantErr: `read the settings the dev session changes: code: 396, .*; a limit in the URL's query string, in ` +
				`the settings of the connection's user, its roles or its profile or in the server's default stopped the read`,
		},
		{
			name: "a read a time limit stops",
			err:  &clickhousedriver.Exception{Code: 159, Message: "Timeout exceeded: elapsed 1.538 ms, maximum: 1 ms"},
			wantErr: `read the settings the dev session changes: code: 159, .*; a time limit in the URL's query string, ` +
				`in the settings of the connection's user, its roles or its profile or in the server's default stopped the read`,
		},
		{name: "filters that are not hex", text: "{}\n", wantErr: `read the settings the dev session changes: additional_table_filters: .*`},
		{name: "a line without a value", text: "7B7D\nmax_threads", wantErr: `read the settings the dev session changes: the server listed "max_threads"`},
		{name: "a value that is not hex", text: "7B7D\nmax_threads\tzz\t30\tMaxThreads", wantErr: `.*: the server listed "max_threads\\tzz\\t30\\tMaxThreads"`},
		{name: "a line without a default", text: "7B7D\nmax_threads\t32", wantErr: `.*: the server listed "max_threads\\t32"`},
		{name: "a default that is not hex", text: "7B7D\nmax_threads\t32\tzz\tMaxThreads", wantErr: `.*: the server listed "max_threads\\t32\\tzz\\tMaxThreads"`},
		{name: "a line without a type", text: "7B7D\nmax_threads\t32\t3330", wantErr: `.*: the server listed "max_threads\\t32\\t3330"`},
		{name: "a line with a field too many", text: "7B7D\nmax_threads\t32\t3330\tMaxThreads\tx", wantErr: `.*: the server listed "max_threads\\t32\\t3330\\tMaxThreads\\tx"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := changedReadServer{printingServer: printingServer{sent: new([]string)}, row: answer{text: test.text, err: test.err}}

			err := validateSession(c, server, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.Not(qt.ErrorIs), replay.ErrRefused)
		})
	}
}

// A limit is allowed where it adds a bound: at any value above 0 where the
// server's default is none, and no looser than the default where the default
// is a bound. A maximum that 0 lifts is allowed at the default and below it,
// above 0; a maximum strictest at 0 at the default, below it and at 0; a
// minimum that 0 lifts at the default and above it.
func TestSessionGuardValidateSession_HappyPathLimit(t *testing.T) {
	tests := []struct {
		name    string
		setting [4]string
	}{
		{name: "a maximum 0 lifts, raised from a default of none", setting: [4]string{"max_rows_to_read", "1000", "0", "UInt64"}},
		{name: "a maximum 0 lifts, at a default of none", setting: [4]string{"max_rows_to_read", "0", "0", "UInt64"}},
		{name: "a maximum 0 lifts, as a span of time", setting: [4]string{"max_execution_time", "0.5", "0", "Seconds"}},
		{name: "a maximum 0 lifts, at its default bound", setting: [4]string{"max_partitions_per_insert_block", "100", "100", "UInt64"}},
		{name: "a maximum 0 lifts, below its default bound", setting: [4]string{"max_partitions_per_insert_block", "50", "100", "UInt64"}},
		{name: "a maximum 0 lifts, at 1", setting: [4]string{"max_query_size", "1", "262144", "UInt64"}},
		{name: "a maximum 0 lifts, below a default past 2^53", setting: [4]string{"max_partition_size_to_drop", "9007199254740992", "9007199254740993", "UInt64"}},
		{name: "a table drop size, which Ptah's cleanup lifts", setting: [4]string{"max_table_size_to_drop", "1", "50000000000", "UInt64"}},
		{name: "a maximum strictest at 0, at its default", setting: [4]string{"max_expanded_ast_elements", "500000", "500000", "UInt64"}},
		{name: "a maximum strictest at 0, below its default", setting: [4]string{"max_expanded_ast_elements", "1000", "500000", "UInt64"}},
		{name: "a maximum strictest at 0, at 0", setting: [4]string{"max_expanded_ast_elements", "0", "500000", "UInt64"}},
		{name: "a check delay below its default", setting: [4]string{"timeout_before_checking_execution_speed", "0.000001", "10", "Seconds"}},
		{name: "a minimum 0 lifts, raised from a default of none", setting: [4]string{"min_execution_speed", "1000", "0", "UInt64"}},
		{name: "a minimum 0 lifts, at its default bound", setting: [4]string{"min_execution_speed", "1000", "1000", "UInt64"}},
		{name: "a minimum 0 lifts, above its default bound", setting: [4]string{"min_execution_speed", "5000", "1000", "UInt64"}},
		{name: "readonly at 2", setting: [4]string{"readonly", "2", "0", "UInt64"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := printingServer{sent: new([]string), changed: [][4]string{test.setting}}

			err := validateSession(c, server, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.IsNil)
		})
	}
}

// A limit that lifts or loosens a bound the server's default sets is refused,
// on every run: a maximum 0 lifts, raised past its default or set to 0 where
// the default is a bound; a maximum strictest at 0, raised past its default;
// a minimum 0 lifts, lowered below its default or set to 0 where the default
// is a bound; and a value that is not a number or is negative.
func TestSessionGuardValidateSession_FailurePathLimit(t *testing.T) {
	tests := []struct {
		name    string
		setting [4]string
		listed  string
	}{
		{name: "a maximum 0 lifts, raised past its default", setting: [4]string{"max_partitions_per_insert_block", "1000", "100", "UInt64"}, listed: `max_partitions_per_insert_block = "1000"`},
		{name: "a maximum 0 lifts, at 0 under a default bound", setting: [4]string{"max_partitions_per_insert_block", "0", "100", "UInt64"}, listed: `max_partitions_per_insert_block = "0"`},
		{name: "a query size raised past its default", setting: [4]string{"max_query_size", "1048576", "262144", "UInt64"}, listed: `max_query_size = "1048576"`},
		{name: "a drop size at 0", setting: [4]string{"max_partition_size_to_drop", "0", "50000000000", "UInt64"}, listed: `max_partition_size_to_drop = "0"`},
		{name: "a maximum 0 lifts, above a default past 2^53", setting: [4]string{"max_partition_size_to_drop", "9007199254740993", "9007199254740992", "UInt64"}, listed: `max_partition_size_to_drop = "9007199254740993"`},
		{name: "a maximum strictest at 0, raised past its default", setting: [4]string{"max_expanded_ast_elements", "600000", "500000", "UInt64"}, listed: `max_expanded_ast_elements = "600000"`},
		{name: "a check delay raised past its default", setting: [4]string{"timeout_before_checking_execution_speed", "20", "10", "Seconds"}, listed: `timeout_before_checking_execution_speed = "20"`},
		{name: "a check delay at 0, which lifts the estimated time", setting: [4]string{"timeout_before_checking_execution_speed", "0", "10", "Seconds"}, listed: `timeout_before_checking_execution_speed = "0"`},
		{name: "a minimum 0 lifts, below its default bound", setting: [4]string{"min_execution_speed", "10", "1000", "UInt64"}, listed: `min_execution_speed = "10"`},
		{name: "a minimum 0 lifts, at 0 under a default bound", setting: [4]string{"min_execution_speed", "0", "1000", "UInt64"}, listed: `min_execution_speed = "0"`},
		{name: "a negative value", setting: [4]string{"max_rows_to_read", "-1", "0", "Int64"}, listed: `max_rows_to_read = "-1"`},
		{name: "a value that is not a number", setting: [4]string{"max_rows_to_read", "auto", "0", "UInt64"}, listed: `max_rows_to_read = "auto"`},
		{name: "a default that is not a number", setting: [4]string{"max_rows_to_read", "1000", "auto", "UInt64"}, listed: `max_rows_to_read = "1000"`},
	}
	for _, trusted := range []bool{false, true} {
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s trusted=%t", test.name, trusted), func(t *testing.T) {
				c := qt.New(t)
				server := printingServer{sent: new([]string), changed: [][4]string{test.setting}}

				err := validateSession(c, server, replay.Scope{Database: "ptah_dev", TrustedSQL: trusted})

				c.Assert(err, qt.ErrorMatches, sessionRefusal(test.listed))
				c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			})
		}
	}
}

// The guard asks the server whether the cleanup's drops can run on the
// session by running the cleanup's own SETTINGS clause, so a session the
// server refuses the clause on is refused before the history runs, on every
// run, with the server's reason: a READONLY constraint and a MIN constraint
// above 0 of the profile fail it with code 452, and readonly = 1 with code
// 164. A session where the clause runs at readonly = 2 is refused too: the
// replay creates tables, which the server refuses there.
func TestSessionGuardValidateSession_FailurePathDropSettings(t *testing.T) {
	const refused = `the server refuses SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0, which ` +
		`Ptah's cleanup ends each DROP with, on the dev session \(code %d: %s\), so a table larger than the limit ` +
		`would stay behind after the replay; give the dev connection a user whose settings profile lets both ` +
		`settings change to 0, with no READONLY constraint and no MIN constraint above 0, and leave readonly out ` +
		`of the dev URL and the profile`
	const readOnly = `the dev session is read-only \(readonly = 2\), and the replay creates its revision table and ` +
		`the history's objects, which the server refuses in read-only mode with code 164; leave readonly out of ` +
		`the dev URL and of the settings profile of the connection's user`
	const readOnlyRefused = `the dev session is read-only \(code 164: %s\), and the replay creates its revision ` +
		`table and the history's objects, which the server refuses in read-only mode; leave readonly out of the dev ` +
		`URL and of the settings profile of the connection's user`
	tests := []struct {
		name     string
		readonly uint64
		err      error
		wantErr  string
	}{
		{
			name:    "a MIN constraint above 0",
			err:     &clickhousedriver.Exception{Code: 452, Message: "Setting max_table_size_to_drop shouldn't be less than 1"},
			wantErr: fmt.Sprintf(refused, 452, "Setting max_table_size_to_drop shouldn't be less than 1"),
		},
		{
			name:    "a READONLY constraint",
			err:     &clickhousedriver.Exception{Code: 452, Message: "Setting max_partition_size_to_drop should not be changed"},
			wantErr: fmt.Sprintf(refused, 452, "Setting max_partition_size_to_drop should not be changed"),
		},
		{
			name:    "readonly = 1",
			err:     &clickhousedriver.Exception{Code: 164, Message: "Cannot modify 'max_table_size_to_drop' setting in readonly mode"},
			wantErr: fmt.Sprintf(readOnlyRefused, "Cannot modify 'max_table_size_to_drop' setting in readonly mode"),
		},
		{name: "readonly = 2", readonly: 2, wantErr: readOnly},
	}
	for _, trusted := range []bool{false, true} {
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s trusted=%t", test.name, trusted), func(t *testing.T) {
				c := qt.New(t)
				server := printingServer{sent: new([]string), readonly: test.readonly, dropSettingsErr: test.err}

				err := validateSession(c, server, replay.Scope{Database: "ptah_dev", TrustedSQL: trusted})

				c.Assert(err, qt.ErrorMatches, test.wantErr)
				c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			})
		}
	}
}

// A probe that fails for any other reason is no refusal: the guard reports
// the failed read, with the hints of a failed read after it.
func TestSessionGuardValidateSession_FailurePathDropSettingsUnread(t *testing.T) {
	c := qt.New(t)
	server := printingServer{
		sent:            new([]string),
		dropSettingsErr: &clickhousedriver.Exception{Code: 497, Message: "Not enough privileges"},
	}

	err := validateSession(c, server, replay.Scope{Database: "ptah_dev"})

	c.Assert(err, qt.ErrorMatches, `read whether the dev session can lift the limits on a dropped table's size: `+
		`code: 497, message: Not enough privileges; .*`)
	c.Assert(err, qt.Not(qt.ErrorIs), replay.ErrRefused)
}

// The probe is the cleanup's own clause: the SETTINGS the ClickHouse
// descriptor ends each drop of a cleanup with, which lifts both drop sizes.
func TestSessionGuardValidateSession_HappyPathDropSettingsProbe(t *testing.T) {
	c := qt.New(t)
	described, ok := platform.Lookup(platform.ClickHouse)
	c.Assert(ok, qt.IsTrue)
	lifted := make([]string, 0, len(clickhouselimits.DropSizeSettings))
	for _, name := range clickhouselimits.DropSizeSettings {
		lifted = append(lifted, name+" = 0")
	}
	var probes []string

	err := validateSession(c, printingServer{sent: new([]string), probes: &probes}, replay.Scope{Database: "ptah_dev"})

	c.Assert(err, qt.IsNil)
	c.Assert(described.Cleanup.DropSettings, qt.Equals, "SETTINGS "+strings.Join(lifted, ", "))
	c.Assert(probes, qt.DeepEquals, []string{"SELECT toUInt64(getSetting('readonly')) " + described.Cleanup.DropSettings})
}

// The guard asks the server whether the cleanup can read which table holds a
// materialized view's rows, with the cleanup's own clause, so a session whose
// settings profile pins the setting is refused before the history runs, on
// every run: without the setting the cleanup after the replay refuses and
// leaves the replay's objects. A constraint that forbids the value 1 fails the
// clause with code 452, a CONST one and a MAX 0 alike, measured on 24.10 and
// 26.11, and read-only mode with code 164.
func TestSessionGuardValidateSession_FailurePathStorageUUIDSetting(t *testing.T) {
	const constrained = `the server refuses SETTINGS show_table_uuid_in_table_create_query_if_not_nil = 1 on the ` +
		`dev session \(code 452: %s\), and Ptah's cleanup reads with that clause which table holds each ` +
		`materialized view's rows; without it the cleanup after the replay refuses to drop a view that owns ` +
		`storage and leaves the replay's objects behind; give the dev connection a user whose settings profile ` +
		`lets show_table_uuid_in_table_create_query_if_not_nil change, with no constraint that forbids the value 1`
	const readOnly = `the dev session may not change show_table_uuid_in_table_create_query_if_not_nil in ` +
		`read-only mode \(code 164: %s\), and Ptah's cleanup sets it to read which table holds each ` +
		`materialized view's rows; without it the cleanup after the replay refuses to drop a view that owns ` +
		`storage and leaves the replay's objects behind; leave readonly out of the dev URL and of the settings ` +
		`profile of the connection's user`
	tests := []struct {
		name    string
		err     error
		wantErr string
	}{
		{
			name:    "a CONST constraint",
			err:     &clickhousedriver.Exception{Code: 452, Message: "Setting show_table_uuid_in_table_create_query_if_not_nil should not be changed"},
			wantErr: fmt.Sprintf(constrained, "Setting show_table_uuid_in_table_create_query_if_not_nil should not be changed"),
		},
		{
			name:    "a MAX 0 constraint",
			err:     &clickhousedriver.Exception{Code: 452, Message: "Setting show_table_uuid_in_table_create_query_if_not_nil shouldn't be greater than false"},
			wantErr: fmt.Sprintf(constrained, "Setting show_table_uuid_in_table_create_query_if_not_nil shouldn't be greater than false"),
		},
		{
			name:    "read-only mode",
			err:     &clickhousedriver.Exception{Code: 164, Message: "Cannot modify 'show_table_uuid_in_table_create_query_if_not_nil' setting in readonly mode"},
			wantErr: fmt.Sprintf(readOnly, "Cannot modify 'show_table_uuid_in_table_create_query_if_not_nil' setting in readonly mode"),
		},
	}
	for _, trusted := range []bool{false, true} {
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s trusted=%t", test.name, trusted), func(t *testing.T) {
				c := qt.New(t)
				server := printingServer{sent: new([]string), uuidSettingErr: test.err}

				err := validateSession(c, server, replay.Scope{Database: "ptah_dev", TrustedSQL: trusted})

				c.Assert(err, qt.ErrorMatches, test.wantErr)
				c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			})
		}
	}
}

// A probe of the setting that fails for any other reason is no refusal: the
// guard reports the failed read.
func TestSessionGuardValidateSession_FailurePathStorageUUIDSettingUnread(t *testing.T) {
	c := qt.New(t)
	server := printingServer{
		sent:           new([]string),
		uuidSettingErr: &clickhousedriver.Exception{Code: 497, Message: "Not enough privileges"},
	}

	err := validateSession(c, server, replay.Scope{Database: "ptah_dev"})

	c.Assert(err, qt.ErrorMatches, `read whether the dev session can set show_table_uuid_in_table_create_query_if_not_nil: `+
		`code: 497, message: Not enough privileges; .*`)
	c.Assert(err, qt.Not(qt.ErrorIs), replay.ErrRefused)
}

// The probe of the setting is the clause the cleanup reads view storage with.
func TestSessionGuardValidateSession_HappyPathStorageUUIDSettingProbe(t *testing.T) {
	c := qt.New(t)
	var probes []string

	err := validateSession(c, printingServer{sent: new([]string), uuidProbes: &probes}, replay.Scope{Database: "ptah_dev"})

	c.Assert(err, qt.IsNil)
	c.Assert(probes, qt.DeepEquals, []string{"SELECT toUInt64(1) " + chviewstorage.Settings})
}

// A statement that sets an overflow mode to anything but throw keeps what it
// has when the limit that mode cuts is reached, and returns success. Under a
// session that bounds such a limit it stops at the session's bound, where
// production runs it under the server's default and stores every row, so the
// guard refuses it on every run, wherever the statement sets the mode, and
// also where the statement lifts the limit itself. A switch of the settings
// profile is refused under such a session too, since the profile can set the
// mode. Measured on both lines, an INSERT ... SELECT of 1000000 rows with
// read_overflow_mode = 'break' stores 65409 of them under max_rows_to_read =
// 5.
func TestSessionGuardValidate_FailurePathCutStatement(t *testing.T) {
	const cut = `clickhouse migration replay rejects %s setting because the dev session bounds %s, so the statement ` +
		`stops at that bound and keeps what it has, where production runs it under the server's default and keeps ` +
		`every row; leave the overflow mode out of the statement, also where the statement sets the limit itself, or ` +
		`remove the limit from the dev URL or from the settings profile of the connection's user`
	const profile = `clickhouse migration replay rejects profile setting because the dev session bounds %s, and a ` +
		`settings profile can set their overflow mode to break, so the statement can stop at that bound and keep what ` +
		`it has, where production runs it under the server's default and keeps every row; leave the profile out of ` +
		`the migration, or remove the limits from the dev URL or from the settings profile of the connection's user`
	readLimit := [][4]string{{"max_rows_to_read", "5", "0", "UInt64"}}
	tests := []struct {
		name      string
		changed   [][4]string
		statement string
		wantErr   string
	}{
		{
			name:      "a read cut",
			changed:   [][4]string{{"max_rows_to_read", "5", "0", "UInt64"}},
			statement: "INSERT INTO t SELECT number FROM numbers(1000000) SETTINGS read_overflow_mode = 'break'",
			wantErr:   fmt.Sprintf(cut, "read_overflow_mode", "max_rows_to_read"),
		},
		{
			name:      "both read limits",
			changed:   [][4]string{{"max_rows_to_read", "5", "0", "UInt64"}, {"max_bytes_to_read", "1000", "0", "UInt64"}},
			statement: "INSERT INTO t SELECT number FROM numbers(1000000) SETTINGS read_overflow_mode = 'break'",
			wantErr:   fmt.Sprintf(cut, "read_overflow_mode", "max_rows_to_read, max_bytes_to_read"),
		},
		{
			name:      "a time cut in a subquery, written in capitals",
			changed:   [][4]string{{"max_execution_time", "1", "0", "Seconds"}},
			statement: "INSERT INTO t SELECT x FROM (SELECT number AS x FROM numbers(10) SETTINGS timeout_overflow_mode = 'BREAK')",
			wantErr:   fmt.Sprintf(cut, "timeout_overflow_mode", "max_execution_time"),
		},
		{
			name:      "a distinct cut",
			changed:   [][4]string{{"max_bytes_in_distinct", "100", "0", "UInt64"}},
			statement: "INSERT INTO t SELECT DISTINCT number % 1000 FROM numbers(100000) SETTINGS distinct_overflow_mode = 'break'",
			wantErr:   fmt.Sprintf(cut, "distinct_overflow_mode", "max_bytes_in_distinct"),
		},
		{
			name:      "a set cut",
			changed:   [][4]string{{"max_rows_in_set", "10", "0", "UInt64"}},
			statement: "INSERT INTO t SELECT number FROM numbers(100000) WHERE number IN (SELECT number FROM numbers(50000)) SETTINGS set_overflow_mode = 'break'",
			wantErr:   fmt.Sprintf(cut, "set_overflow_mode", "max_rows_in_set"),
		},
		{
			name:      "a cut in a CTE",
			changed:   readLimit,
			statement: "INSERT INTO t WITH s AS (SELECT number FROM numbers(1000000) SETTINGS read_overflow_mode = 'break') SELECT number FROM s",
			wantErr:   fmt.Sprintf(cut, "read_overflow_mode", "max_rows_to_read"),
		},
		{
			name:      "a cut in a UNION branch",
			changed:   readLimit,
			statement: "INSERT INTO t SELECT 1 UNION ALL SELECT number FROM numbers(1000000) SETTINGS read_overflow_mode = 'break'",
			wantErr:   fmt.Sprintf(cut, "read_overflow_mode", "max_rows_to_read"),
		},
		{
			name:      "a cut in a view",
			changed:   readLimit,
			statement: "CREATE VIEW v AS SELECT number FROM numbers(1000000) SETTINGS read_overflow_mode = 'break'",
			wantErr:   fmt.Sprintf(cut, "read_overflow_mode", "max_rows_to_read"),
		},
		{
			name:      "a cut in a materialized view",
			changed:   readLimit,
			statement: "CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY n AS SELECT number AS n FROM numbers(1000000) SETTINGS read_overflow_mode = 'break'",
			wantErr:   fmt.Sprintf(cut, "read_overflow_mode", "max_rows_to_read"),
		},
		{
			name:      "a cut in an ALTER UPDATE",
			changed:   readLimit,
			statement: "ALTER TABLE t UPDATE n = n + 1 WHERE n IN (SELECT number FROM numbers(1000000)) SETTINGS read_overflow_mode = 'break'",
			wantErr:   fmt.Sprintf(cut, "read_overflow_mode", "max_rows_to_read"),
		},
		{
			name:      "a cut in a CREATE ... AS SELECT",
			changed:   readLimit,
			statement: "CREATE TABLE c ENGINE = MergeTree ORDER BY n AS SELECT number AS n FROM numbers(1000000) SETTINGS read_overflow_mode = 'break'",
			wantErr:   fmt.Sprintf(cut, "read_overflow_mode", "max_rows_to_read"),
		},
		{
			name:      "a backticked mode",
			changed:   readLimit,
			statement: "INSERT INTO t SELECT number FROM numbers(1000000) SETTINGS `read_overflow_mode` = 'break'",
			wantErr:   fmt.Sprintf(cut, "read_overflow_mode", "max_rows_to_read"),
		},
		{
			name:      "a statement that lifts the limit itself",
			changed:   readLimit,
			statement: "INSERT INTO t SELECT number FROM numbers(1000000) SETTINGS max_rows_to_read = 0, read_overflow_mode = 'break'",
			wantErr:   fmt.Sprintf(cut, "read_overflow_mode", "max_rows_to_read"),
		},
		{
			name:      "a SET of a profile",
			changed:   readLimit,
			statement: "SET profile = 'cuts'",
			wantErr:   fmt.Sprintf(profile, "max_rows_to_read"),
		},
		{
			name:      "a profile in a statement's settings",
			changed:   readLimit,
			statement: "INSERT INTO t SELECT number FROM numbers(1000000) SETTINGS profile = 'cuts'",
			wantErr:   fmt.Sprintf(profile, "max_rows_to_read"),
		},
		{
			name:      "a backticked profile in a subquery",
			changed:   readLimit,
			statement: "INSERT INTO t SELECT n FROM (SELECT number AS n FROM numbers(1000000) SETTINGS `profile` = 'cuts')",
			wantErr:   fmt.Sprintf(profile, "max_rows_to_read"),
		},
		{
			name: "a profile under limits of three modes",
			changed: [][4]string{
				{"max_rows_to_read", "5", "0", "UInt64"}, {"max_rows_in_set", "10", "0", "UInt64"},
				{"max_execution_time", "60", "0", "Seconds"}, {"max_memory_usage", "10000000000", "0", "UInt64"},
			},
			statement: "SET profile = 'cuts'",
			wantErr:   fmt.Sprintf(profile, "max_rows_to_read, max_rows_in_set, max_execution_time"),
		},
	}
	for _, trusted := range []bool{false, true} {
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s trusted=%t", test.name, trusted), func(t *testing.T) {
				c := qt.New(t)
				guard := sessionGuard(c, printingServer{sent: new([]string), changed: test.changed})

				err := guard.Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: trusted})

				c.Assert(err, qt.ErrorMatches, test.wantErr)
				c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			})
		}
	}
}

// An overflow mode a statement sets replays where the session bounds no limit
// that mode cuts: with no limit, with a limit at the server's default, with a
// limit another mode cuts, with a limit no mode cuts, and with the mode set to
// throw. So does a switch of the settings profile where the session bounds no
// limit a mode cuts. Measured on both lines, max_estimated_execution_time does not run
// under timeout_overflow_mode = 'break', and the statement stores every row,
// as without the limit. The run trusts its SQL: on one that does not, the
// type rule refuses a statement that sets an enumeration such as an overflow
// mode.
func TestSessionGuardValidate_HappyPathCutStatement(t *testing.T) {
	const readCut = "INSERT INTO t SELECT number FROM numbers(1000000) SETTINGS read_overflow_mode = 'break'"
	tests := []struct {
		name      string
		changed   [][4]string
		statement string
	}{
		{name: "no limit", statement: readCut},
		{name: "a limit at the default, from a profile", changed: [][4]string{{"max_rows_to_read", "0", "0", "UInt64"}}, statement: readCut},
		{name: "a limit another mode cuts", changed: [][4]string{{"max_rows_in_set", "10", "0", "UInt64"}}, statement: readCut},
		{
			name:      "a limit no mode cuts",
			changed:   [][4]string{{"max_estimated_execution_time", "1", "0", "Seconds"}},
			statement: "INSERT INTO t SELECT number FROM numbers(3000) WHERE sleepEachRow(0.001) = 0 SETTINGS timeout_overflow_mode = 'break'",
		},
		{
			name:      "the mode set to throw",
			changed:   [][4]string{{"max_rows_to_read", "5", "0", "UInt64"}},
			statement: "INSERT INTO t SELECT number FROM numbers(1000000) SETTINGS read_overflow_mode = 'throw'",
		},
		{name: "a SET of a profile under no limit", statement: "SET profile = 'cuts'"},
		{
			name:      "a profile under a limit at the default",
			changed:   [][4]string{{"max_rows_to_read", "0", "0", "UInt64"}},
			statement: "INSERT INTO t SELECT number FROM numbers(1000000) SETTINGS profile = 'cuts'",
		},
		{
			name:      "a profile under a limit no mode cuts",
			changed:   [][4]string{{"max_memory_usage", "10000000000", "0", "UInt64"}},
			statement: "SET profile = 'cuts'",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			guard := sessionGuard(c, printingServer{sent: new([]string), changed: test.changed})

			err := guard.Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: true})

			c.Assert(err, qt.IsNil)
		})
	}
}
