package clickhousereplay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// A run that does not trust its SQL refuses an INSERT whose rows begin with
// the word SETTINGS, which the server reads as settings when a user profile or
// the connection turns allow_settings_after_format_in_insert on.
func TestGuardValidate_FailurePathSettingsAfterRowsStart(t *testing.T) {
	const wantErr = `clickhouse migration replay rejects SETTINGS after FORMAT or VALUES because with ` +
		`allow_settings_after_format_in_insert on, which a user profile or the connection can set, the server reads ` +
		`that list as settings of the statement, where the guard reads it as the statement's rows; write the settings ` +
		`before FORMAT or VALUES, or quote the first value of the rows`
	tests := []struct {
		name      string
		statement string
	}{
		{
			name: "an errors file after a CSV format name",
			statement: "INSERT INTO ptah_dev.s FORMAT CSV SETTINGS input_format_record_errors_file_path = 'x.log', " +
				"input_format_allow_errors_num = 5\n\"a\"\n1,2,3,4",
		},
		{
			name: "a format schema query after a Protobuf format name",
			statement: "INSERT INTO ptah_dev.s FORMAT Protobuf SETTINGS format_schema_source = 'query', " +
				"format_schema = 'SELECT throwIf(1, ''x'')', format_schema_message_name = 'M' x",
		},
		{name: "settings after VALUES", statement: "INSERT INTO ptah_dev.s VALUES SETTINGS max_threads = 2 ('b')"},
		{name: "settings after comments, in lower case", statement: "INSERT INTO ptah_dev.s FORMAT CSV /* rows */ -- next\nsettings max_threads = 2\n1"},
		{name: "settings after the header's own", statement: "INSERT INTO ptah_dev.s SETTINGS max_threads = 1 FORMAT TSV\nSETTINGS max_threads = 2"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := typedSessionGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorMatches, wantErr)
		})
	}
}

// Rows that begin with anything but the bare word SETTINGS are rows, and a run
// that trusts its SQL accepts rows that begin with it too.
func TestGuardValidate_HappyPathSettingsAfterRowsStart(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
	}{
		{name: "a quoted first value", statement: "INSERT INTO ptah_dev.s FORMAT CSV\n\"SETTINGS\",1"},
		{name: "the word as a value of VALUES", statement: "INSERT INTO ptah_dev.s VALUES ('SETTINGS')"},
		{name: "settings before the format name", statement: "INSERT INTO ptah_dev.s SETTINGS max_threads = 2 FORMAT CSV\n1"},
		{name: "the word first on a trusted run", statement: "INSERT INTO ptah_dev.s FORMAT CSV SETTINGS max_threads = 2\n1", trusted: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := typedSessionGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.IsNil)
		})
	}
}

// A setting that moves where the server's reading of a statement as SQL
// begins or ends is refused on every run, set to anything but 0 or false.
func TestGuardValidate_FailurePathGrammarSetting(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
		wantErr   string
	}{
		{
			name:      "settings after the format, for the session",
			statement: "SET allow_settings_after_format_in_insert = 1",
			wantErr: `clickhouse migration replay rejects allow_settings_after_format_in_insert setting because the server ` +
				`reads a SETTINGS list after an INSERT's FORMAT name or VALUES keyword as settings of the statement, ` +
				`where the guard reads it as the statement's rows; leave the setting out of the migration`,
		},
		{
			name:      "settings after the format, for the session of a trusted run",
			statement: "SET allow_settings_after_format_in_insert = 1",
			trusted:   true,
			wantErr:   `.* rejects allow_settings_after_format_in_insert setting because .*`,
		},
		{
			name:      "settings after the format, with no value",
			statement: "SET allow_settings_after_format_in_insert",
			trusted:   true,
			wantErr:   `.* rejects allow_settings_after_format_in_insert setting because .*`,
		},
		{
			name:      "settings after the format, as a string",
			statement: "SET allow_settings_after_format_in_insert = 'false'",
			trusted:   true,
			wantErr:   `.* rejects allow_settings_after_format_in_insert setting because .*`,
		},
		{
			name:      "settings after the format, in an INSERT's settings",
			statement: "INSERT INTO ptah_dev.s SETTINGS allow_settings_after_format_in_insert = 1 FORMAT CSV\n1",
			trusted:   true,
			wantErr:   `.* rejects allow_settings_after_format_in_insert setting because .*`,
		},
		{
			name:      "an implicit SELECT for the session",
			statement: "SET implicit_select = true",
			trusted:   true,
			wantErr: `clickhouse migration replay rejects implicit_select setting because the server runs a statement ` +
				"that begins with an expression as a SELECT \\(measured: `1 \\+ 2` returns 3 on 26.11 and 24.10\\), " +
				`where the guard reads a statement by the word it begins with; leave the setting out of the migration`,
		},
		{
			name:      "an implicit SELECT in a statement's settings",
			statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a SETTINGS implicit_select = 1",
			wantErr:   `.* rejects implicit_select setting because .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := typedSessionGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// A grammar setting set to 0 or false changes nothing the guard reads.
func TestGuardValidate_HappyPathGrammarSetting(t *testing.T) {
	for _, statement := range []string{
		"SET allow_settings_after_format_in_insert = 0",
		"SET implicit_select = false",
		"INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a SETTINGS implicit_select = FALSE",
	} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)

			err := typedSessionGuard(c).Validate(statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.IsNil)
		})
	}
}

// A run that does not trust its SQL refuses the query cache turned on, in a
// SET or in SETTINGS, with a value or without one.
func TestGuardValidate_FailurePathQueryCache(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{
			name:      "a shared cache entry that outlives the run",
			statement: "SELECT count() FROM ptah_dev.t SETTINGS use_query_cache = 1, query_cache_ttl = 999999999, query_cache_share_between_users = 1",
			wantErr: `clickhouse migration replay rejects use_query_cache setting because it lets the server keep the ` +
				`statement's result in a cache that outlives the run and the dev database, and that a later statement ` +
				`reading a table of the same name may read instead of the table; leave the setting out of the migration`,
		},
		{name: "a cache turned on with no value", statement: "SELECT count() FROM ptah_dev.t SETTINGS use_query_cache", wantErr: `.* rejects use_query_cache setting because .*`},
		{name: "a cache turned on for the session", statement: "SET use_query_cache = 1", wantErr: `.* rejects use_query_cache setting because .*`},
		{name: "a cache turned on with another number", statement: "SELECT count() FROM ptah_dev.t SETTINGS use_query_cache = 2", wantErr: `.* rejects use_query_cache setting because .*`},
		{
			name:      "writes to the cache",
			statement: "SELECT count() FROM ptah_dev.t SETTINGS enable_writes_to_query_cache = true, use_query_cache = 0",
			wantErr:   `.* rejects enable_writes_to_query_cache setting because .*`,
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

// The query cache left off is accepted, and a run that trusts its SQL
// accepts it on.
func TestGuardValidate_HappyPathQueryCache(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
	}{
		{name: "the cache off", statement: "SELECT count() FROM ptah_dev.t SETTINGS use_query_cache = 0, query_cache_ttl = 60"},
		{name: "the cache on for a trusted run's session", statement: "SET use_query_cache = 1", trusted: true},
		{name: "the cache on in a trusted run's statement", statement: "SELECT count() FROM ptah_dev.t SETTINGS use_query_cache = 1", trusted: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := typedSessionGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.IsNil)
		})
	}
}

// A column or a table called settings is a name, not a list of settings: the
// server reads no setting there, so a run that does not trust its SQL accepts
// it.
func TestGuardValidate_HappyPathNamedSettings(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "the last column", statement: "CREATE TABLE ptah_dev.k (id UInt64, settings String) ENGINE = MergeTree ORDER BY id"},
		{name: "the first column", statement: "CREATE TABLE ptah_dev.k (settings String, id UInt64) ENGINE = MergeTree ORDER BY id"},
		{name: "a column with a comment", statement: "CREATE TABLE ptah_dev.k (id UInt64, settings JSON COMMENT 'payload') ENGINE = MergeTree ORDER BY id"},
		{name: "a column added", statement: "ALTER TABLE ptah_dev.k ADD COLUMN settings String"},
		{name: "a nullable column added", statement: "ALTER TABLE ptah_dev.k ADD COLUMN IF NOT EXISTS settings Nullable(String) AFTER id"},
		{name: "a sort key before the engine's settings", statement: "CREATE TABLE ptah_dev.k (id UInt64, settings String) ENGINE = MergeTree ORDER BY settings SETTINGS index_granularity = 8192"},
		{name: "a column sorted descending", statement: "INSERT INTO ptah_dev.t SELECT id FROM ptah_dev.k ORDER BY settings DESC"},
		{name: "a table", statement: "CREATE TABLE ptah_dev.settings (key String, value String) ENGINE = MergeTree ORDER BY key"},
		{name: "rows of a table", statement: "INSERT INTO ptah_dev.settings VALUES ('a', 'b')"},
		{name: "rows of a table's columns", statement: "INSERT INTO ptah_dev.settings (key, value) VALUES ('a', 'b')"},
		{name: "rows of a table, as the server prints them", statement: "INSERT INTO ptah_dev.settings FORMAT Values ('a', 'b')"},
		{name: "a column named as a setting of text", statement: "INSERT INTO ptah_dev.settings (format) VALUES ('x')"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := typedSessionGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.IsNil)
		})
	}
}

// A list that gives one setting a value is read whole, so a name the server
// does not list does not hide the settings after it.
func TestGuardValidate_FailurePathNamedSettings(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{
			name:      "a setting of text after an unlisted name",
			statement: "INSERT INTO ptah_dev.s SELECT x FROM ptah_dev.a SETTINGS String, format_schema_source = 'query'",
			wantErr:   `.* rejects String setting because the server's system.settings lists no setting of that name, .*`,
		},
		{
			name: "a setting of text after a dotted custom name",
			statement: "INSERT INTO ptah_dev.s SETTINGS SQL_a.b = 1, input_format_record_errors_file_path = 'x.log' " +
				"FORMAT CSV\n1",
			wantErr: `.* rejects SQL_a.b setting because the server's system.settings lists no setting of that name, .*`,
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
