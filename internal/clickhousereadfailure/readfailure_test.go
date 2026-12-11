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
		profile         = "the settings profile of the connection's user"
		readSettings    = "the server refuses or empties every query of a session whose URL query string or settings profile sets dialect to anything but clickhouse, use_query_cache, offset, page or additional_result_filter: remove the setting from the URL or the profile"
		unknownURLLimit = "a limit in the URL's query string or in " + profile + " stopped the read"
	)
	tests := []struct {
		name   string
		err    error
		origin clickhousereadfailure.Origin
		want   string
	}{
		{
			name:   "a memory limit, the URL unknown",
			err:    &clickhousedriver.Exception{Code: 241, Message: "Query memory limit exceeded"},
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
			name:   "an AST depth limit, the URL unknown",
			err:    &clickhousedriver.Exception{Code: 167, Message: "AST is too deep. Maximum: 10"},
			origin: clickhousereadfailure.UnknownURL(),
			want:   unknownURLLimit,
		},
		{
			name:   "a time limit, the URL unknown",
			err:    &clickhousedriver.Exception{Code: 159, Message: "Timeout exceeded"},
			origin: clickhousereadfailure.UnknownURL(),
			want:   "a time limit in the URL's query string or in " + profile + " stopped the read",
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
			want:   "a limit in the URL's settings max_result_bytes or in " + profile + " stopped the read",
		},
		{
			name:   "a limit on a URL that sets none",
			err:    &clickhousedriver.Exception{Code: 241, Message: "Query memory limit exceeded"},
			origin: clickhousereadfailure.FromURL([]string{"log_comment"}),
			want:   "a limit in " + profile + " stopped the read",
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
