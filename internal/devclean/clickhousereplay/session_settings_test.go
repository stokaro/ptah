package clickhousereplay_test

import (
	"context"
	"database/sql"
	"errors"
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

// A session that changes a setting the guard refuses a SET of is refused
// before any statement is read: the dev URL's query string or a settings
// profile sets it for every statement. A refusal that holds for a SET on every
// run holds on a run that trusts its SQL too.
func TestSessionGuardValidateSession_FailurePathChangedSetting(t *testing.T) {
	tests := []struct {
		name    string
		changed [][3]string
		filters string
		trusted bool
		wantErr string
	}{
		{
			name:    "a format override",
			changed: [][3]string{{"input_format", "String", "Values"}},
			trusted: true,
			wantErr: `the dev session changes the setting input_format from the server's default \(system.settings reads "Values"\), ` +
				`which the dev URL's query string or a settings profile of the connection's user sets, and the clickhouse ` +
				`replay guard refuses a SET of it: it replaces the format the statement names, .*; remove the setting ` +
				`from the URL or the profile`,
		},
		{
			name:    "a grammar setting",
			changed: [][3]string{{"allow_settings_after_format_in_insert", "Bool", "1"}},
			trusted: true,
			wantErr: `the dev session changes the setting allow_settings_after_format_in_insert .*: the server reads a SETTINGS list after .*`,
		},
		{
			name:    "a dialect",
			changed: [][3]string{{"dialect", "Dialect", "kusto"}},
			trusted: true,
			wantErr: `the dev session changes the setting dialect .*: the server reads every later statement of the session in that language, .*`,
		},
		{
			name:    "limit, whose value the read does not see",
			changed: [][3]string{{"limit", "UInt64", "0"}},
			trusted: true,
			wantErr: `the dev session changes the setting limit from the server's default \(it is set, and the server hides its value from this read\), .*: it changes what every later read of the session returns, .*`,
		},
		{
			name:    "offset, whose value the read does not see",
			changed: [][3]string{{"offset", "UInt64", "0"}},
			trusted: true,
			wantErr: `the dev session changes the setting offset from the server's default \(it is set, and the server hides its value from this read\), .*: it changes what every later read of the session returns, .*`,
		},
		{
			name:    "page",
			changed: [][3]string{{"page", "Double", "0"}},
			trusted: true,
			wantErr: `the dev session changes the setting page from the server's default \(it is set, and the server hides its value from this read\), .*: every later query of the session pages its result: .*`,
		},
		{
			name:    "a result filter",
			changed: [][3]string{{"additional_result_filter", "String", "1"}},
			trusted: true,
			wantErr: `the dev session changes the setting additional_result_filter .*: the server reads its value as SQL, .*`,
		},
		{
			name:    "table filters that hide the changed settings",
			filters: "{'system.settings':'NOT changed'}",
			trusted: true,
			wantErr: `the dev session changes the setting additional_table_filters from the server's default ` +
				`\(system.settings reads "\{'system.settings':'NOT changed'\}"\), .*: its value is a map, .*`,
		},
		{
			name:    "an overflow mode that breaks",
			changed: [][3]string{{"result_overflow_mode", "OverflowMode", "break"}},
			trusted: true,
			wantErr: `the dev session changes the setting result_overflow_mode .*: it changes what every later read .*`,
		},
		{
			name:    "a database other than the URL's",
			changed: [][3]string{{"database", "String", "prod"}},
			trusted: true,
			wantErr: `the dev session changes the setting database from the server's default \(system.settings reads "prod"\).*: the server reads its value as SQL, or as the name of a table or a database, .*`,
		},
		{
			name:    "a map",
			changed: [][3]string{{"some_map", "Map(String, String)", "{'a':'b'}"}},
			trusted: true,
			wantErr: `the dev session changes the setting some_map .*: its value is a map, which the guard does not read: .*`,
		},
		{
			name:    "a text setting, by its type",
			changed: [][3]string{{"format_schema_source", "String", "query"}},
			wantErr: `the dev session changes the setting format_schema_source .*: its type on the server is String, and a run ` +
				`that does not trust its SQL accepts .*`,
		},
		{
			name:    "an errors file, by its type",
			changed: [][3]string{{"input_format_record_errors_file_path", "String", "x.log"}},
			wantErr: `the dev session changes the setting input_format_record_errors_file_path .*: its type on the server is String, .*`,
		},
		{
			name:    "an enumeration, by its type",
			changed: [][3]string{{"default_table_engine", "DefaultTableEngine", "Log"}},
			wantErr: `the dev session changes the setting default_table_engine .*: its type on the server is DefaultTableEngine, .*`,
		},
		{
			name:    "the query cache",
			changed: [][3]string{{"use_query_cache", "Bool", "1"}},
			wantErr: `the dev session changes the setting use_query_cache .*: it lets the server keep the statement's result .*`,
		},
		{
			name: "the refused setting after accepted ones",
			changed: [][3]string{
				{"database", "String", "ptah_dev"}, {"max_execution_time", "Seconds", "60"},
				{"implicit_select", "Bool", "true"},
			},
			trusted: true,
			wantErr: `the dev session changes the setting implicit_select .*: the server runs a statement that begins with an expression .*`,
		},
		{
			name:    "a value with a quote and a line break",
			changed: [][3]string{{"output_format", "String", "a'b\nc"}},
			trusted: true,
			wantErr: `the dev session changes the setting output_format from the server's default \(system.settings reads "a'b\\nc"\).*: it replaces the format .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := printingServer{sent: new([]string), changed: test.changed, filters: test.filters}

			err := validateSession(c, server, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
		})
	}
}

// A session that changes only settings a SET of which the guard accepts is
// accepted, as is one whose refused settings a run that trusts its SQL
// accepts a SET of.
func TestSessionGuardValidateSession_HappyPathChangedSetting(t *testing.T) {
	tests := []struct {
		name    string
		changed [][3]string
		filters string
		trusted bool
	}{
		{name: "nothing changed"},
		{
			name: "what a plain URL changes on 26.11",
			changed: [][3]string{
				{"database", "String", "ptah_dev"}, {"enable_producing_buckets_out_of_order_in_aggregation", "Bool", "0"},
			},
		},
		{name: "a number", changed: [][3]string{{"max_execution_time", "Seconds", "60"}}},
		{name: "readonly", changed: [][3]string{{"readonly", "UInt64", "1"}}},
		{name: "a listed text setting", changed: [][3]string{{"date_time_input_format", "DateTimeInputFormat", "best_effort"}}},
		{name: "a grammar setting turned off", changed: [][3]string{{"implicit_select", "Bool", "0"}}},
		{name: "the query cache turned off", changed: [][3]string{{"use_query_cache", "Bool", "false"}}},
		{name: "an overflow mode that throws", changed: [][3]string{{"read_overflow_mode", "OverflowMode", "throw"}}, trusted: true},
		{name: "empty table filters", filters: "{}"},
		{name: "a text setting on a trusted run", changed: [][3]string{{"format_schema_source", "String", "query"}}, trusted: true},
		{name: "the query cache on a trusted run", changed: [][3]string{{"use_query_cache", "Bool", "1"}}, trusted: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := printingServer{sent: new([]string), changed: test.changed, filters: test.filters}

			err := validateSession(c, server, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.IsNil)
		})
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
		{name: "a line without a type", text: "7B7D\nmax_threads", wantErr: `read the settings the dev session changes: the server listed "max_threads"`},
		{name: "a value that is not hex", text: "7B7D\nmax_threads\tMaxThreads\t2", wantErr: `.*: the server listed "max_threads\\tMaxThreads\\t2"`},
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
