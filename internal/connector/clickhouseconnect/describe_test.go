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
// server's message gives it, or the settings that make the server refuse or
// empty every query. 24.10 fails it with code 115 for
// ?insert_select_deduplicate=auto, a setting 26.11 has.
func TestServiceDescribe_FailurePathVersionRead(t *testing.T) {
	tests := []struct {
		name    string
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
			request := connector.Request{Parsed: &url.URL{Scheme: "clickhouse", Host: "127.0.0.1:9", Path: "/dev"}}

			got, err := clickhouseconnect.Service{}.Describe(c.Context(), &connector.Pool{DB: db.SQL}, request, catalog.ServerInfo{})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got.Version, qt.Equals, "")
		})
	}
}
