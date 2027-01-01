package clickhousereplay_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/dataext"
	"ptah.run/internal/devclean/replay"
)

// A run that does not trust its SQL accepts a setting of a number, boolean or
// time span type, the settings the allowlist names, and a table's storage
// settings, wherever the statement writes them.
func TestGuardValidate_HappyPathSettingType(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "a session UInt64", statement: "SET mutations_sync = 2"},
		{name: "another session UInt64", statement: "SET alter_sync = 2"},
		{name: "a session Bool", statement: "SET allow_experimental_json_type = 1"},
		{name: "a Seconds in a statement's SETTINGS", statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a SETTINGS max_execution_time = 60"},
		{name: "a MaxThreads with an exponent", statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a SETTINGS max_threads = 1e3"},
		{name: "a fraction with an exponent", statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a SETTINGS max_execution_time = 1.5e3, mutations_sync = 1"},
		{name: "a negative exponent", statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a SETTINGS max_execution_time = 1e-3, mutations_sync = 1"},
		{name: "a fraction with no leading digit", statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a SETTINGS max_execution_time = .5e1, mutations_sync = 1"},
		{name: "a setting with no value", statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a SETTINGS optimize_on_insert, max_threads = 2"},
		{name: "an INSERT's settings before its rows", statement: "INSERT INTO ptah_dev.t SETTINGS async_insert = 0, wait_for_async_insert = 1 VALUES (1)"},
		{
			name: "overflow modes set to throw",
			statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a SETTINGS " +
				"read_overflow_mode = 'throw', read_overflow_mode_leaf = 'throw', timeout_overflow_mode = 'throw'",
		},
		{name: "the allowed DDL output mode", statement: "SET distributed_ddl_output_mode = 'none'"},
		{name: "the allowed join algorithm", statement: "INSERT INTO ptah_dev.t SELECT a.x FROM ptah_dev.a JOIN ptah_dev.b ON a.x = b.x SETTINGS join_algorithm = 'hash'"},
		{name: "the allowed DateTime input format", statement: "SET date_time_input_format = 'best_effort'"},
		{name: "the allowed time zone", statement: "SET session_timezone = 'Asia/Tokyo'"},
		{
			name: "MergeTree settings of text and of an enumeration",
			statement: "CREATE TABLE ptah_dev.t (k Nullable(UInt64)) ENGINE = MergeTree ORDER BY k SETTINGS allow_nullable_key = 1, " +
				"storage_policy = 'default', lightweight_mutation_projection_mode = 'rebuild'",
		},
		{
			name:      "a query setting of a number among an engine's settings",
			statement: "CREATE TABLE ptah_dev.t (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192, max_threads = 2",
		},
		{
			name:      "a setting of another table engine",
			statement: "CREATE TABLE ptah_dev.t (k UInt64) ENGINE = Memory SETTINGS min_rows_to_keep = 10, max_rows_to_keep = 100",
		},
		{
			name:      "a column's settings",
			statement: "CREATE TABLE ptah_dev.t (s String SETTINGS (max_compress_block_size = 1000000)) ENGINE = MergeTree ORDER BY tuple()",
		},
		{
			name:      "the query's settings after an engine's",
			statement: "CREATE TABLE ptah_dev.t ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192 AS SELECT x FROM ptah_dev.a SETTINGS max_threads = 2",
		},
		{name: "a statement that sets nothing", statement: "INSERT INTO ptah_dev.t SELECT settings FROM ptah_dev.a"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := typedSessionGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.IsNil)
		})
	}
}

// A run that trusts its SQL accepts a setting of any type, and one the
// server does not list, which the server then refuses itself.
func TestGuardValidate_HappyPathSettingTypeTrusted(t *testing.T) {
	for _, statement := range []string{
		"INSERT INTO ptah_dev.s SETTINGS format_schema_source = 'query', format_schema = 'SELECT 1', format_schema_message_name = 'M' FORMAT Protobuf",
		"SET format_schema_source = 'query'",
		"SET session_timezone = 'UTC'",
		"SET SQL_custom = 'x'",
	} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)

			err := typedSessionGuard(c).Validate(statement, replay.Scope{Database: "ptah_dev", TrustedSQL: true})

			c.Assert(err, qt.IsNil)
		})
	}
}

// A run that does not trust its SQL refuses a setting of any other type, a
// name the server does not list, and a list it does not read to its end,
// naming the setting and its type.
func TestGuardValidate_FailurePathSettingType(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{
			name: "a query in a format schema setting",
			statement: "INSERT INTO ptah_dev.s SETTINGS format_schema_source = 'query', " +
				"format_schema = 'SELECT throwIf(1, ''ran'')', format_schema_message_name = 'M' FORMAT Protobuf",
			wantErr: `clickhouse migration replay rejects format_schema_source setting because its type on the server is String, ` +
				`and a run that does not trust its SQL accepts a setting of a number, boolean or time span type, ` +
				`an overflow mode set to throw, or one of date_time_input_format, distributed_ddl_output_mode, join_algorithm and session_timezone: ` +
				`a setting of text can make the server run SQL ` +
				`or write a file that no clause of the statement names; leave the setting out of the migration`,
		},
		{
			name:      "a format schema source for the session",
			statement: "SET format_schema_source = 'query'",
			wantErr:   `.* rejects format_schema_source setting because its type on the server is String, .*`,
		},
		{
			name: "an errors file",
			statement: "INSERT INTO ptah_dev.s SETTINGS input_format_record_errors_file_path = 'x.log', " +
				"input_format_allow_errors_num = 5 FORMAT CSV\n1,2,3",
			wantErr: `.* rejects input_format_record_errors_file_path setting because its type on the server is String, .*`,
		},
		{
			name:      "a deduplication token",
			statement: "INSERT INTO ptah_dev.t SETTINGS insert_deduplication_token = 'a' VALUES (1)",
			wantErr:   `.* rejects insert_deduplication_token setting because its type on the server is String, .*`,
		},
		{
			name:      "a character",
			statement: "INSERT INTO ptah_dev.t SETTINGS format_csv_delimiter = ';' FORMAT CSV\n1;2",
			wantErr:   `.* rejects format_csv_delimiter setting because its type on the server is Char, .*`,
		},
		{
			name:      "an enumeration",
			statement: "SET dialect = 'clickhouse'",
			wantErr:   `.* rejects dialect setting because its type on the server is Dialect, .*`,
		},
		{
			name:      "an overflow mode that cuts a result short",
			statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a SETTINGS read_overflow_mode = 'break'",
			wantErr:   `.* rejects read_overflow_mode setting because its type on the server is OverflowMode, .*`,
		},
		{
			name:      "an overflow mode with no value",
			statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a SETTINGS max_threads = 2, timeout_overflow_mode",
			wantErr:   `.* rejects timeout_overflow_mode setting because its type on the server is OverflowMode, .*`,
		},
		{
			name:      "a setting after an overflow mode set to throw",
			statement: "INSERT INTO ptah_dev.s SELECT x FROM ptah_dev.a SETTINGS read_overflow_mode = 'throw', format_schema_source = 'query'",
			wantErr:   `.* rejects format_schema_source setting because .*`,
		},
		{
			name:      "a name in another letter case",
			statement: "SET MAX_THREADS = 2",
			wantErr: `clickhouse migration replay rejects MAX_THREADS setting because the server's system.settings lists ` +
				`no setting of that name, so the guard cannot read its type; leave the setting out of the migration`,
		},
		{
			name:      "a custom setting",
			statement: "SET SQL_custom = 'x'",
			wantErr:   `.* rejects SQL_custom setting because the server's system.settings lists no setting of that name, .*`,
		},
		{
			name:      "a setting after a number the lexer splits",
			statement: "INSERT INTO ptah_dev.s SELECT x FROM ptah_dev.a SETTINGS max_threads = 1e3, format_schema_source = 'query'",
			wantErr:   `.* rejects format_schema_source setting because .*`,
		},
		{
			name:      "a setting after a setting with no value",
			statement: "INSERT INTO ptah_dev.s SELECT x FROM ptah_dev.a SETTINGS optimize_on_insert, format_schema_source = 'query'",
			wantErr:   `.* rejects format_schema_source setting because .*`,
		},
		{
			name: "a query setting of text among an engine's settings",
			statement: "CREATE TABLE ptah_dev.t (k UInt64) ENGINE = MergeTree ORDER BY k " +
				"SETTINGS index_granularity = 8192, input_format_record_errors_file_path = 'x.log'",
			wantErr: `.* rejects input_format_record_errors_file_path setting because its type on the server is String, .*`,
		},
		{
			name:      "a MergeTree setting outside an engine clause",
			statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a SETTINGS storage_policy = 'default'",
			wantErr:   `.* rejects storage_policy setting because the server's system.settings lists no setting of that name, .*`,
		},
		{
			name: "a dictionary's settings",
			statement: "CREATE DICTIONARY ptah_dev.d (k UInt64, v String) PRIMARY KEY k SOURCE(NULL()) " +
				"LAYOUT(FLAT()) LIFETIME(0) SETTINGS(format_schema_source = 'query')",
			wantErr: `.* rejects format_schema_source setting because its type on the server is String, .*`,
		},
		{
			// Neither line lists a refresh setting in any system table, so its
			// type cannot be read.
			name: "a refreshable view's refresh setting",
			statement: "CREATE MATERIALIZED VIEW ptah_dev.mv REFRESH EVERY 1 HOUR SETTINGS refresh_retries = 3 " +
				"TO ptah_dev.t AS SELECT x FROM ptah_dev.a",
			wantErr: `.* rejects refresh_retries setting because the server's system.settings lists no setting of that name, .*`,
		},
		{
			name:      "a number split by a comment",
			statement: "INSERT INTO ptah_dev.s SELECT x FROM ptah_dev.a SETTINGS max_threads = 1/**/e3, format_schema_source = 'query'",
			wantErr: `clickhouse migration replay rejects settings list because the guard does not read the list to its end, ` +
				`so it cannot tell which settings the statement sets; write each setting as name = literal, ` +
				`and end the list where its clause ends`,
		},
		{
			name:      "a session list with more after it",
			statement: "SET max_threads = 2 3",
			wantErr:   `.* rejects settings list because the guard does not read the list to its end, .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := typedSessionGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// Before a session is read the guard knows no setting's type, and refuses
// every setting on a run that does not trust its SQL.
func TestGuardValidate_FailurePathSettingTypeWithoutSession(t *testing.T) {
	c := qt.New(t)

	err := clickHouseGuard(c).Validate("SET mutations_sync = 2", replay.Scope{Database: "ptah_dev"})

	c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects mutations_sync setting because the guard accepts `+
		`a setting by its type on the server, and no session was read to take the types from; leave the setting out of the migration`)
}

// settingsUnreadServer is a dev session whose system.settings cannot be read
// past the settings the session changes, of which there are none.
type settingsUnreadServer struct {
	printingServer
}

func (s settingsUnreadServer) QueryRowContext(ctx context.Context, query string, args ...any) dataext.Row {
	if strings.Contains(query, "system.settings") && !strings.Contains(query, "WHERE changed") {
		return answer{err: errors.New("not enough privileges")}
	}
	return s.printingServer.QueryRowContext(ctx, query, args...)
}

// A session whose settings cannot be read leaves every setting refused on a
// run that does not trust its SQL, with the reason.
func TestSessionGuardValidate_FailurePathSettingsUnread(t *testing.T) {
	c := qt.New(t)
	reader, ok := clickHouseGuard(c).(replay.SessionGuard)
	c.Assert(ok, qt.IsTrue)
	guard, err := reader.ValidateSession(c.Context(), settingsUnreadServer{printingServer{sent: new([]string)}}, replay.Scope{Database: "ptah_dev"})
	c.Assert(err, qt.IsNil)

	err = guard.Validate("SET mutations_sync = 2", replay.Scope{Database: "ptah_dev"})

	c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects mutations_sync setting because the guard accepts `+
		`a setting by its type on the server, and Ptah could not read the server's system.settings: not enough privileges; `+
		`leave the setting out of the migration`)
}
