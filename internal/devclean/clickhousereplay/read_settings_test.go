package clickhousereplay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// A setting whose value is SQL text, or a table or a database, is refused in
// a SET on every run and in a statement's SETTINGS on a run that does not
// trust its SQL. A SET of a setting that cuts what later reads return, and a
// map value anywhere, are refused on every run.
func TestGuardValidate_FailurePathReadSetting(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
		wantErr   string
	}{
		{
			name: "a result filter that calls url, in an INSERT's SETTINGS",
			statement: "INSERT INTO ptah_dev.t SELECT s FROM ptah_dev.a SETTINGS additional_result_filter = " +
				"'(SELECT count() FROM url(''http://127.0.0.1:9/x.csv'', CSV, ''a String'')) >= 0'",
			wantErr: `clickhouse migration replay rejects additional_result_filter setting because the server reads its value as SQL.*`,
		},
		{
			name: "a result filter in a view's SETTINGS",
			statement: "CREATE VIEW ptah_dev.v AS SELECT s FROM ptah_dev.a SETTINGS additional_result_filter = " +
				"'(SELECT count() FROM url(''http://127.0.0.1:9/x.csv'', CSV, ''a String'')) >= 0'",
			wantErr: `clickhouse migration replay rejects additional_result_filter setting because the server reads its value as SQL.*`,
		},
		{
			name:      "a session result filter",
			statement: "SET additional_result_filter = '0'",
			wantErr:   `clickhouse migration replay rejects additional_result_filter setting because the server reads its value as SQL.*`,
		},
		{
			name:      "a session result filter on a trusted run",
			statement: "SET additional_result_filter = '0'",
			trusted:   true,
			wantErr:   `clickhouse migration replay rejects additional_result_filter setting because the server reads its value as SQL.*`,
		},
		{
			name:      "a quoted name in upper case after another setting",
			statement: "SET max_threads = 1, `ADDITIONAL_RESULT_FILTER` = '0'",
			wantErr:   `clickhouse migration replay rejects additional_result_filter setting because .*`,
		},
		{
			name:      "a custom key",
			statement: "SET parallel_replicas_custom_key = 'x'",
			wantErr:   `clickhouse migration replay rejects parallel_replicas_custom_key setting because the server reads its value as SQL.*`,
		},
		{
			name:      "the current database",
			statement: "SET database = 'prod'",
			wantErr:   `clickhouse migration replay rejects database setting because the server reads its value as SQL, or as the name of a table or a database.*`,
		},
		{
			name:      "a session table filter map",
			statement: "SET additional_table_filters = {'ptah_dev.t': 'x > 0'}",
			wantErr:   `clickhouse migration replay rejects additional_table_filters setting because its value is a map.*`,
		},
		{
			name:      "a map in a statement's SETTINGS on a trusted run",
			statement: "INSERT INTO ptah_dev.t SELECT 1 SETTINGS http_response_headers = {'a': 'b'}",
			trusted:   true,
			wantErr:   `clickhouse migration replay rejects http_response_headers setting because its value is a map.*`,
		},
		{
			name:      "a session limit",
			statement: "SET limit = 1",
			wantErr:   `clickhouse migration replay rejects limit setting because it changes what every later read of the session returns.*`,
		},
		{
			name:      "a session offset after another setting on a trusted run",
			statement: "SET max_threads = 1, offset = 1",
			trusted:   true,
			wantErr:   `clickhouse migration replay rejects offset setting because it changes what every later read .*`,
		},
		{
			name:      "an overflow mode that breaks",
			statement: "SET result_overflow_mode = 'break'",
			wantErr:   `clickhouse migration replay rejects result_overflow_mode setting because it changes what every later read .*`,
		},
		{
			name:      "a leaf overflow mode that breaks",
			statement: "SET read_overflow_mode_leaf = 'break'",
			wantErr:   `clickhouse migration replay rejects read_overflow_mode_leaf setting because it changes what every later read .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// A setting that changes nothing the guard reads replays: a limit in one
// statement's SETTINGS, an overflow mode that throws, a table setting, and on
// a run that trusts its SQL, a filter in one statement's SETTINGS.
func TestGuardValidate_HappyPathReadSetting(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
	}{
		{name: "a session setting the guard does not read", statement: "SET max_threads = 1"},
		{name: "an overflow mode that throws", statement: "SET result_overflow_mode = 'throw'"},
		{name: "a limit in one statement's SETTINGS", statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a SETTINGS limit = 1"},
		{name: "a table setting", statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192"},
		{
			name:      "a result filter in one statement's SETTINGS on a trusted run",
			statement: "INSERT INTO ptah_dev.t SELECT s FROM ptah_dev.a SETTINGS additional_result_filter = 's > 0'",
			trusted:   true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.IsNil)
		})
	}
}
