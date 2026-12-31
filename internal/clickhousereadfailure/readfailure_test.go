package clickhousereadfailure_test

import (
	"errors"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clickhousereadfailure"
)

// The hint names the cause the server's code gives, and places a limit or an
// unreadable value in the URL's settings where the caller knows them, in the
// URL's query string where it does not, and in the settings profile of the
// connection's user.
func TestHint(t *testing.T) {
	const (
		profile         = "the settings of the connection's user, its roles or its profile"
		readSettings    = "the server refuses or empties every query of a session whose URL query string or settings profile sets dialect to anything but clickhouse, use_query_cache, offset, page or additional_result_filter: remove the setting from the URL or the profile"
		unknownURLLimit = "a limit in the URL's query string, in " + profile + " or in the server's default stopped the read"
	)
	tests := []struct {
		name   string
		err    error
		origin clickhousereadfailure.Origin
		want   string
	}{
		{
			name:   "a query memory limit on 26.11, the URL unknown",
			err:    &clickhousedriver.Exception{Code: 241, Message: "Query memory limit exceeded: would use 1.13 MiB (attempt to allocate chunk of 0.00 B)"},
			origin: clickhousereadfailure.UnknownURL(),
			want:   "max_memory_usage in the URL's query string, in " + profile + " or in the server's default stopped the read",
		},
		{
			name:   "a query memory limit on 24.10, its setting in the URL",
			err:    &clickhousedriver.Exception{Code: 241, Message: "Memory limit (for query) exceeded: would use 6.52 MiB (attempt to allocate chunk of 6833680 bytes)"},
			origin: clickhousereadfailure.FromURL([]string{"max_memory_usage", "max_rows_to_read"}),
			want:   "a limit in the URL's settings max_memory_usage, in " + profile + " or in the server's default stopped the read",
		},
		{
			name:   "a user memory limit on 26.11, its setting in the URL",
			err:    &clickhousedriver.Exception{Code: 241, Message: "User memory limit exceeded: would use 1.13 MiB (attempt to allocate chunk of 0.00 B)"},
			origin: clickhousereadfailure.FromURL([]string{"max_memory_usage", "max_memory_usage_for_user"}),
			want:   "a limit in the URL's settings max_memory_usage_for_user, in " + profile + " or in the server's default stopped the read",
		},
		{
			name:   "a user memory limit on 24.10, the URL unknown",
			err:    &clickhousedriver.Exception{Code: 241, Message: "Memory limit (for user) exceeded: would use 6.51 MiB (attempt to allocate chunk of 6821136 bytes)"},
			origin: clickhousereadfailure.UnknownURL(),
			want:   "max_memory_usage_for_user in the URL's query string, in " + profile + " or in the server's default stopped the read",
		},
		{
			name:   "the server's memory limit on 26.11, a memory limit in the URL",
			err:    &clickhousedriver.Exception{Code: 241, Message: "(total) memory limit exceeded: would use 1.75 GiB (attempt to allocate chunk of 512.00 MiB)"},
			origin: clickhousereadfailure.FromURL([]string{"max_memory_usage"}),
			want:   "the server's memory limit, max_server_memory_usage in its configuration, stopped the read: no setting of the session raises it",
		},
		{
			name:   "the server's memory limit on 24.10, the URL unknown",
			err:    &clickhousedriver.Exception{Code: 241, Message: "Memory limit (total) exceeded: would use 1.50 GiB (attempt to allocate chunk of 268435456 bytes)"},
			origin: clickhousereadfailure.UnknownURL(),
			want:   "the server's memory limit, max_server_memory_usage in its configuration, stopped the read: no setting of the session raises it",
		},
		{
			name:   "a memory limit of another spelling, the URL unknown",
			err:    &clickhousedriver.Exception{Code: 241, Message: "Memory limit exceeded"},
			origin: clickhousereadfailure.UnknownURL(),
			want:   unknownURLLimit,
		},
		{
			name:   "a result limit, the URL unknown",
			err:    &clickhousedriver.Exception{Code: 396, Message: "Limit for result exceeded"},
			origin: clickhousereadfailure.UnknownURL(),
			want:   unknownURLLimit,
		},
		{
			name:   "a column limit, the URL unknown",
			err:    &clickhousedriver.Exception{Code: 161, Message: "Limit for number of columns to read exceeded. Requested: 5, maximum: 1"},
			origin: clickhousereadfailure.UnknownURL(),
			want:   unknownURLLimit,
		},
		{
			name:   "a set limit, its setting in the URL",
			err:    &clickhousedriver.Exception{Code: 191, Message: "Limit for rows or bytes in set exceeded, max rows: 1.00, current rows: 2.00"},
			origin: clickhousereadfailure.FromURL([]string{"max_rows_in_set"}),
			want:   "a limit in the URL's settings max_rows_in_set, in " + profile + " or in the server's default stopped the read",
		},
		{
			name:   "a temporary column limit, its setting in the URL",
			err:    &clickhousedriver.Exception{Code: 166, Message: "Too many temporary non-const columns:\nname. Maximum: 1"},
			origin: clickhousereadfailure.FromURL([]string{"log_comment", "max_temporary_non_const_columns"}),
			want:   "a limit in the URL's settings max_temporary_non_const_columns, in " + profile + " or in the server's default stopped the read",
		},
		{
			name:   "readonly, set in the URL",
			err:    &clickhousedriver.Exception{Code: 164, Message: "ptah_user: Cannot execute query in readonly mode"},
			origin: clickhousereadfailure.FromURL([]string{"readonly"}),
			want:   "a limit in the URL's settings readonly, in " + profile + " or in the server's default stopped the read",
		},
		{
			name:   "a setting a read-only session may not change, readonly in the URL",
			err:    &clickhousedriver.Exception{Code: 164, Message: "Cannot modify 'show_table_uuid_in_table_create_query_if_not_nil' setting in readonly mode"},
			origin: clickhousereadfailure.FromURL([]string{"max_rows_to_read", "readonly"}),
			want: "the session may not change show_table_uuid_in_table_create_query_if_not_nil, which the read sets: " +
				"a read-only setting in the URL's settings readonly or in " + profile + " forbids it",
		},
		{
			name:   "a setting a read-only session may not change, the URL unknown",
			err:    &clickhousedriver.Exception{Code: 164, Message: "Cannot modify 'show_table_uuid_in_table_create_query_if_not_nil' setting in readonly mode"},
			origin: clickhousereadfailure.UnknownURL(),
			want: "the session may not change show_table_uuid_in_table_create_query_if_not_nil, which the read sets: " +
				"a read-only setting in the URL's query string or in " + profile + " forbids it",
		},
		{
			name:   "a CONST constraint of the settings profile",
			err:    &clickhousedriver.Exception{Code: 452, Message: "Setting show_table_uuid_in_table_create_query_if_not_nil should not be changed"},
			origin: clickhousereadfailure.FromURL(nil),
			want: "the session may not change show_table_uuid_in_table_create_query_if_not_nil, which the read sets: " +
				"a constraint on it in " + profile + " forbids the value",
		},
		{
			name:   "a MIN constraint of the settings profile",
			err:    &clickhousedriver.Exception{Code: 452, Message: "Setting max_table_size_to_drop shouldn't be less than 1"},
			origin: clickhousereadfailure.UnknownURL(),
			want: "the session may not change max_table_size_to_drop, which the read sets: " +
				"a constraint on it in " + profile + " forbids the value",
		},
		{
			name:   "an AST depth limit, the URL unknown",
			err:    &clickhousedriver.Exception{Code: 167, Message: "AST is too deep. Maximum: 10"},
			origin: clickhousereadfailure.UnknownURL(),
			want:   unknownURLLimit,
		},
		{
			name:   "a time limit, the URL unknown",
			err:    &clickhousedriver.Exception{Code: 159, Message: "Timeout exceeded"},
			origin: clickhousereadfailure.UnknownURL(),
			want:   "a time limit in the URL's query string, in " + profile + " or in the server's default stopped the read",
		},
		{
			name:   "a value the server cannot read, the URL unknown",
			err:    &clickhousedriver.Exception{Code: 27, Message: "Cannot parse input"},
			origin: clickhousereadfailure.UnknownURL(),
			want:   "the server cannot read a setting value in the URL's query string: check the values it sends",
		},
		{
			name:   "a value the server cannot read, on a URL that sends no setting",
			err:    &clickhousedriver.Exception{Code: 27, Message: "Cannot parse input"},
			origin: clickhousereadfailure.FromURL(nil),
			want:   readSettings,
		},
		{
			name:   "a value the server cannot read, on a URL that sends settings",
			err:    &clickhousedriver.Exception{Code: 27, Message: "Cannot parse input"},
			origin: clickhousereadfailure.FromURL([]string{"log_comment", "max_query_size"}),
			want:   "the server cannot read a setting value in the URL's query string: check the values of log_comment, max_query_size",
		},
		{
			name:   "a result limit beside a setting that is no limit",
			err:    &clickhousedriver.Exception{Code: 396, Message: "Limit for result exceeded"},
			origin: clickhousereadfailure.FromURL([]string{"log_comment", "max_result_bytes"}),
			want:   "a limit in the URL's settings max_result_bytes, in " + profile + " or in the server's default stopped the read",
		},
		{
			name:   "a limit on a URL that sets none",
			err:    &clickhousedriver.Exception{Code: 241, Message: "Query memory limit exceeded"},
			origin: clickhousereadfailure.FromURL([]string{"log_comment"}),
			want:   "a limit in " + profile + " or in the server's default stopped the read",
		},
		{
			name:   "a setting the server does not know",
			err:    &clickhousedriver.Exception{Code: 115, Message: "Unknown setting 'insert_select_deduplicate'"},
			origin: clickhousereadfailure.UnknownURL(),
			want:   "the URL's query string names insert_select_deduplicate, a setting this server does not know: remove it from the URL",
		},
		{
			name:   "an error that is not the server's",
			err:    errors.New("connection reset"),
			origin: clickhousereadfailure.UnknownURL(),
			want:   readSettings,
		},
		{
			name:   "a code no setting causes",
			err:    &clickhousedriver.Exception{Code: 344, Message: "Support for the Kusto Query Language (KQL) is disabled"},
			origin: clickhousereadfailure.FromURL([]string{"dialect"}),
			want:   readSettings,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(clickhousereadfailure.Hint(test.err, test.origin), qt.Equals, test.want)
		})
	}
}
