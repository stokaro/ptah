package clickhousereplay_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/dataext"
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
		changed [][3]string
		filters string
		listed  string
	}{
		{name: "a Nested column kept", changed: [][3]string{{"flatten_nested", "0", "1"}}, listed: `flatten_nested = "0"`},
		{name: "a join's columns made Nullable", changed: [][3]string{{"join_use_nulls", "1", "0"}}, listed: `join_use_nulls = "1"`},
		{name: "inferred columns not Nullable", changed: [][3]string{{"schema_inference_make_columns_nullable", "0", "3"}}, listed: `schema_inference_make_columns_nullable = "0"`},
		{name: "a CAST that keeps Nullable", changed: [][3]string{{"cast_keep_nullable", "1", "0"}}, listed: `cast_keep_nullable = "1"`},
		{name: "aggregates of nothing as NULL", changed: [][3]string{{"aggregate_functions_null_for_empty", "1", "0"}}, listed: `aggregate_functions_null_for_empty = "1"`},
		{name: "a default table engine", changed: [][3]string{{"default_table_engine", "Log", "MergeTree"}}, listed: `default_table_engine = "Log"`},
		{name: "invalid typed JSON paths skipped", changed: [][3]string{{"type_json_skip_invalid_typed_paths", "1", "0"}}, listed: `type_json_skip_invalid_typed_paths = "1"`},
		{name: "materialized columns written", changed: [][3]string{{"insert_allow_materialized_columns", "1", "0"}}, listed: `insert_allow_materialized_columns = "1"`},
		{name: "a date and time input format", changed: [][3]string{{"date_time_input_format", "best_effort", "basic"}}, listed: `date_time_input_format = "best_effort"`},
		{name: "a session time zone", changed: [][3]string{{"session_timezone", "America/New_York", ""}}, listed: `session_timezone = "America/New_York"`},
		{name: "a suspicious type allowed", changed: [][3]string{{"allow_suspicious_low_cardinality_types", "1", "0"}}, listed: `allow_suspicious_low_cardinality_types = "1"`},
		{name: "an experimental type allowed", changed: [][3]string{{"allow_experimental_json_type", "1", "0"}}, listed: `allow_experimental_json_type = "1"`},
		{name: "a deprecated syntax allowed", changed: [][3]string{{"allow_deprecated_syntax_for_merge_tree", "1", "0"}}, listed: `allow_deprecated_syntax_for_merge_tree = "1"`},
		{name: "omitted fields not defaulted", changed: [][3]string{{"input_format_defaults_for_omitted_fields", "0", "1"}}, listed: `input_format_defaults_for_omitted_fields = "0"`},
		{name: "no merge on insert", changed: [][3]string{{"optimize_on_insert", "0", "1"}}, listed: `optimize_on_insert = "0"`},
		{name: "NULL matched by IN", changed: [][3]string{{"transform_null_in", "1", "0"}}, listed: `transform_null_in = "1"`},
		{name: "an async insert that does not wait", changed: [][3]string{{"wait_for_async_insert", "0", "1"}}, listed: `wait_for_async_insert = "0"`},
		{name: "rows dropped as errors", changed: [][3]string{{"input_format_allow_errors_num", "100", "0"}}, listed: `input_format_allow_errors_num = "100"`},
		{name: "an ALTER that does not wait", changed: [][3]string{{"alter_sync", "0", "1"}}, listed: `alter_sync = "0"`},
		{name: "a format override", changed: [][3]string{{"input_format", "Values", ""}}, listed: `input_format = "Values"`},
		{name: "a grammar setting", changed: [][3]string{{"allow_settings_after_format_in_insert", "1", "0"}}, listed: `allow_settings_after_format_in_insert = "1"`},
		{name: "a dialect", changed: [][3]string{{"dialect", "kusto", "clickhouse"}}, listed: `dialect = "kusto"`},
		{name: "a result filter", changed: [][3]string{{"additional_result_filter", "1", ""}}, listed: `additional_result_filter = "1"`},
		{name: "table filters that hide the changed settings", filters: "{'system.settings':'NOT changed'}", listed: `additional_table_filters = "\{'system.settings':'NOT changed'\}"`},
		{name: "an overflow mode that breaks", changed: [][3]string{{"result_overflow_mode", "break", "throw"}}, listed: `result_overflow_mode = "break"`},
		{name: "a database other than the URL's", changed: [][3]string{{"database", "prod", ""}}, listed: `database = "prod"`},
		{name: "limit, whose value the read does not see", changed: [][3]string{{"limit", "0", "0"}}, listed: `limit \(the server lists it and hides its value from this read\)`},
		{name: "offset, whose value the read does not see", changed: [][3]string{{"offset", "0", "0"}}, listed: `offset \(the server lists it and hides its value from this read\)`},
		{name: "page, whose value the read does not see", changed: [][3]string{{"page", "0", "0"}}, listed: `page \(the server lists it and hides its value from this read\)`},
		{
			name: "limit, beside what 26.11 lists for its read",
			changed: [][3]string{
				{"extremes", "0", "0"}, {"max_result_rows", "0", "0"}, {"max_result_bytes", "0", "0"}, {"limit", "0", "0"}, {"offset", "0", "0"},
				{"database", "ptah_dev", ""}, {"enable_producing_buckets_out_of_order_in_aggregation", "0", "1"},
			},
			listed: `limit \(the server lists it and hides its value from this read\), offset \(the server lists it and hides its value from this read\)`,
		},
		{name: "extremes on", changed: [][3]string{{"extremes", "1", "0"}, {"limit", "0", "0"}}, listed: `extremes = "1", limit \(.*\)`},
		{name: "a value with a quote and a line break", changed: [][3]string{{"output_format", "a'b\nc", ""}}, listed: `output_format = "a'b\\nc"`},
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
	server := printingServer{sent: new([]string), changed: [][3]string{
		{"database", "ptah_dev", ""}, {"flatten_nested", "0", "1"}, {"max_threads", "2", "auto(18)"},
		{"session_timezone", "America/New_York", ""}, {"log_comment", "x", ""}, {"limit", "0", "0"},
	}}

	err := validateSession(c, server, replay.Scope{Database: "ptah_dev", TrustedSQL: true})

	c.Assert(err, qt.ErrorMatches, sessionRefusal(`flatten_nested = "0", session_timezone = "America/New_York", `+
		`limit \(the server lists it and hides its value from this read\)`))
}

// A session that changes only settings that bound or report the work is
// accepted on every run: the limits with their overflow modes at throw, the
// timeouts, threads and block size, the transport and reporting settings,
// database where it names the URL's database, and what a plain connection
// carries on 26.11 and on the integration suite's server with Keeper.
func TestSessionGuardValidateSession_HappyPathChangedSetting(t *testing.T) {
	tests := []struct {
		name    string
		changed [][3]string
		filters string
	}{
		{name: "nothing changed"},
		{
			name: "a settings profile that sets settings to the server's default",
			changed: [][3]string{
				{"join_use_nulls", "0", "0"}, {"database_replicated_allow_only_replicated_engine", "0", "0"},
				{"session_timezone", "", ""},
			},
		},
		{
			name:    "what 26.11 lists at their defaults for a read under a limit",
			changed: [][3]string{{"extremes", "0", "0"}, {"max_result_rows", "0", "0"}, {"max_result_bytes", "0", "0"}},
		},
		{name: "empty table filters", filters: "{}"},
		{
			name:    "what a plain connection changes on 26.11",
			changed: [][3]string{{"database", "ptah_dev", ""}, {"enable_producing_buckets_out_of_order_in_aggregation", "0", "1"}},
		},
		{
			name: "what a plain connection changes on the server with Keeper",
			changed: [][3]string{
				{"database", "ptah_dev", ""}, {"database_replicated_allow_only_replicated_engine", "1", "0"},
				{"enable_producing_buckets_out_of_order_in_aggregation", "0", "1"},
			},
		},
		{
			name: "limits",
			changed: [][3]string{
				{"max_execution_time", "60", "0"}, {"max_memory_usage", "10000000000", "0"}, {"max_rows_to_read", "1000", "0"},
				{"max_query_size", "1048576", "262144"}, {"max_partitions_per_insert_block", "1000", "100"}, {"readonly", "1", "0"},
			},
		},
		{
			name:    "limits with their overflow modes at throw",
			changed: [][3]string{{"max_result_rows", "10", "0"}, {"result_overflow_mode", "throw", "throw"}, {"timeout_overflow_mode", "throw", "throw"}},
		},
		{
			name: "timeouts, threads and block size",
			changed: [][3]string{
				{"max_threads", "2", "auto(18)"}, {"max_insert_threads", "4", "auto(18)"}, {"max_block_size", "7", "65409"},
				{"receive_timeout", "600", "300"}, {"lock_acquire_timeout", "30", "120"},
			},
		},
		{name: "transport", changed: [][3]string{{"network_compression_method", "zstd", "ZSTD"}, {"max_network_bandwidth", "1000000", "0"}}},
		{name: "reporting", changed: [][3]string{{"log_comment", "x", ""}, {"send_logs_level", "trace", "fatal"}, {"log_queries", "0", "1"}}},
		{
			name:    "the bounded URL the engine test replays",
			changed: [][3]string{{"log_comment", "x", ""}, {"max_execution_time", "60", "0"}, {"max_threads", "2", "auto(18)"}},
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
			wantErr: `read the settings the dev session changes: code: 344, .*; the server refuses this read and every later ` +
				`one when the dev URL's query string or a settings profile of the connection's user sets dialect to ` +
				`anything but clickhouse, or sets use_query_cache: remove the setting from the URL or the profile`,
		},
		{name: "filters that are not hex", text: "{}\n", wantErr: `read the settings the dev session changes: additional_table_filters: .*`},
		{name: "a line without a value", text: "7B7D\nmax_threads", wantErr: `read the settings the dev session changes: the server listed "max_threads"`},
		{name: "a value that is not hex", text: "7B7D\nmax_threads\tzz\t30", wantErr: `.*: the server listed "max_threads\\tzz\\t30"`},
		{name: "a line without a default", text: "7B7D\nmax_threads\t32", wantErr: `.*: the server listed "max_threads\\t32"`},
		{name: "a default that is not hex", text: "7B7D\nmax_threads\t32\tzz", wantErr: `.*: the server listed "max_threads\\t32\\tzz"`},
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
