package clickhouseconnect_test

import (
	"database/sql/driver"
	"errors"
	"net/url"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/connector"
	"ptah.run/internal/connector/clickhouseconnect"
	"ptah.run/internal/dbschema/dbtest"
)

// The first read of a session, of the server's version, says what makes it
// fail: a setting of the URL the server does not know, by name where the
// server's message gives it; a time limit or a setting value the server
// cannot read, with the settings the URL sends named and their values left
// out; or the settings that make the server refuse or empty every query.
// 24.10 fails it with code 115 for ?insert_select_deduplicate=auto, a setting
// 26.11 has. The codes and messages are the servers' own, measured on both
// lines. Query parameters clickhouse-go reads itself, such as debug and
// dial_timeout, are not settings and are not named.
func TestServiceDescribe_FailurePathVersionRead(t *testing.T) {
	const (
		parseHint     = `the server cannot read a setting value in the URL's query string: check the values of `
		dialectHint   = `the server refuses or empties every query of a session whose URL query string or settings profile sets dialect to anything but clickhouse, .*`
		bareDSN       = "clickhouse://u:p@127.0.0.1:9/dev"
		withDriverKey = bareDSN + "?debug=false&dial_timeout=1s&"
	)
	tests := []struct {
		name    string
		url     string
		err     error
		wantErr string
	}{
		{
			name: "a setting the server does not know",
			err:  &clickhousedriver.Exception{Code: 115, Message: "Unknown setting 'insert_select_deduplicate'"},
			wantErr: `failed to get ClickHouse version: code: 115, message: Unknown setting 'insert_select_deduplicate'; ` +
				`the URL's query string names insert_select_deduplicate, a setting this server does not know: remove it from the URL`,
		},
		{
			name: "a setting the server does not know, unnamed",
			err:  &clickhousedriver.Exception{Code: 115, Message: "Setting x is neither a builtin setting nor started with the prefix 'custom_'"},
			wantErr: `failed to get ClickHouse version: code: 115, .*; ` +
				`the URL's query string names a setting this server does not know: remove it from the URL`,
		},
		{
			name: "another dialect",
			err:  &clickhousedriver.Exception{Code: 344, Message: "Support for the Kusto Query Language (KQL) is disabled"},
			wantErr: `failed to get ClickHouse version: code: 344, .*; the server refuses or empties every query of a session ` +
				`whose URL query string or settings profile sets dialect to anything but clickhouse, .*`,
		},
		{
			name:    "a number the server cannot read",
			url:     withDriverKey + "max_query_size=1000.5",
			err:     &clickhousedriver.Exception{Code: 27, Message: "Cannot parse input: expected 'eof' before: '.5'"},
			wantErr: `failed to get ClickHouse version: code: 27, .*; ` + parseHint + `max_query_size`,
		},
		{
			name:    "a negative number for an unsigned setting, beside a text setting",
			url:     withDriverKey + "max_threads=-1&log_comment=hunter2",
			err:     &clickhousedriver.Exception{Code: 72, Message: "Unsigned type must not contain '-' symbol"},
			wantErr: `failed to get ClickHouse version: code: 72, .*; ` + parseHint + `log_comment, max_threads`,
		},
		{
			name:    "a Bool the server cannot read",
			url:     bareDSN + "?flatten_nested=maybe",
			err:     &clickhousedriver.Exception{Code: 467, Message: "Cannot parse bool from string 'maybe'"},
			wantErr: `failed to get ClickHouse version: code: 467, .*; ` + parseHint + `flatten_nested`,
		},
		{
			name:    "a character the server cannot read",
			url:     bareDSN + "?format_csv_delimiter=ab",
			err:     &clickhousedriver.Exception{Code: 19, Message: "A setting's value string has to be an exactly one character long"},
			wantErr: `failed to get ClickHouse version: code: 19, .*; ` + parseHint + `format_csv_delimiter`,
		},
		{
			name:    "a time zone the server does not know",
			url:     bareDSN + "?session_timezone=Nowhere/Land",
			err:     &clickhousedriver.Exception{Code: 36, Message: "Invalid time zone: Nowhere/Land"},
			wantErr: `failed to get ClickHouse version: code: 36, .*; ` + parseHint + `session_timezone`,
		},
		{
			name: "a value outside an enumeration with a code of its own",
			url:  bareDSN + "?join_algorithm=x",
			err: &clickhousedriver.Exception{
				Code: 418, Message: "Unexpected value of JoinAlgorithm: 'x'. Must be one of ['full_sorting_merge', 'hash']",
			},
			wantErr: `failed to get ClickHouse version: code: 418, .*; ` + parseHint + `join_algorithm`,
		},
		{
			name:    "a parse failure on a URL that sends no setting",
			url:     withDriverKey,
			err:     &clickhousedriver.Exception{Code: 27, Message: "Cannot parse input: expected 'eof' before: 'abc'"},
			wantErr: `failed to get ClickHouse version: code: 27, .*; ` + dialectHint,
		},
		{
			name:    "a time limit in the URL",
			url:     withDriverKey + "max_execution_time=0.000001",
			err:     &clickhousedriver.Exception{Code: 159, Message: "Timeout exceeded: elapsed 0.531 ms, maximum: 0.001 ms"},
			wantErr: `failed to get ClickHouse version: code: 159, .*; a time limit stopped the first read: check the values of the URL's settings max_execution_time`,
		},
		{
			name: "a time limit on a URL that sends no setting",
			url:  bareDSN,
			err:  &clickhousedriver.Exception{Code: 159, Message: "Timeout exceeded: elapsed 0.531 ms, maximum: 0.001 ms"},
			wantErr: `failed to get ClickHouse version: code: 159, .*; a time limit stopped the first read: check the time ` +
				`limits of the settings profile of the connection's user`,
		},
		{
			name:    "another dialect in the URL",
			url:     bareDSN + "?dialect=kusto",
			err:     &clickhousedriver.Exception{Code: 62, Message: "Syntax error: failed at position 1"},
			wantErr: `failed to get ClickHouse version: code: 62, .*; ` + dialectHint,
		},
		{
			name: "an error that is not the server's",
			err:  errors.New("connection reset"),
			wantErr: `failed to get ClickHouse version: connection reset; the server refuses or empties every query of a ` +
				`session whose URL query string or settings profile sets dialect to anything but clickhouse, .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(c, func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
				return dbtest.QueryResult{}, test.err
			})
			request := connector.Request{URL: test.url, Parsed: &url.URL{Scheme: "clickhouse", Host: "127.0.0.1:9", Path: "/dev"}}

			got, err := clickhouseconnect.Service{}.Describe(c.Context(), &connector.Pool{DB: db.SQL}, request, catalog.ServerInfo{})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got.Version, qt.Equals, "")
		})
	}
}
