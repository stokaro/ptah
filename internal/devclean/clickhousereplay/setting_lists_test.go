package clickhousereplay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// 26.11 reads a name with no value as the setting set to true, so a list may
// begin with one, and a refused setting may be one.
func TestGuardValidate_FailurePathSettingAfterABareName(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{
			name: "an inline disk after a bare name",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS ratio_of_defaults_for_sparse_serialization, " +
				"disk = disk(type = s3, endpoint = 'http://127.0.0.1:9/b/x/', access_key_id = 'a', secret_access_key = 'b')",
			wantErr: `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name:      "table_disk with no value",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS disk = 'web_disk', table_disk",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "a zero-copy Keeper path after a bare name in MODIFY SETTING",
			statement: "ALTER TABLE ptah_dev.t MODIFY SETTING index_granularity, remote_fs_zero_copy_zookeeper_path = '/x'",
			wantErr:   `clickhouse migration replay rejects remote_fs_zero_copy_zookeeper_path setting because .*`,
		},
		{
			name:      "a zero-copy Keeper path after a bare name in SET",
			statement: "SET max_threads, merge_tree_remote_fs_zero_copy_zookeeper_path = '/x'",
			wantErr:   `clickhouse migration replay rejects remote_fs_zero_copy_zookeeper_path setting because .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// A settings list that ends where the server reads neither the end of the
// statement nor a clause is refused, the setting after it unread, on a run
// that trusts its SQL as well. The server refuses each of these lists: an
// expression, a cast and two values in a row are not values to it. An
// implicit alias called settings stands where a list can and is refused too;
// AS or backticks make it a name.
func TestGuardValidate_FailurePathUnreadableSettingList(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
		wantErr   string
	}{
		{
			name:      "an expression",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1 + 1, table_disk = 1",
			wantErr:   `clickhouse migration replay rejects a SETTINGS list that ends at "\+" because the guard reads a list as names, .*`,
		},
		{
			name:      "a cast",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = '1'::UInt64, table_disk = 1",
			wantErr:   `clickhouse migration replay rejects a SETTINGS list that ends at ":" because .*`,
		},
		{
			name:      "two assignments without a comma",
			statement: "ALTER TABLE ptah_dev.t MODIFY SETTING index_granularity = 1 table_disk = 1",
			wantErr:   `clickhouse migration replay rejects a MODIFY SETTING list that ends at "table_disk" because .*`,
		},
		{
			name:      "an action after MODIFY SETTING",
			statement: "ALTER TABLE ptah_dev.t MODIFY SETTING index_granularity = 1, DROP COLUMN y",
			wantErr:   `clickhouse migration replay rejects a MODIFY SETTING list that ends at "COLUMN" because .*`,
		},
		{
			name:      "a group after a comma",
			statement: "SET max_threads = 1, (table_disk = 1)",
			wantErr:   `clickhouse migration replay rejects a SET list that ends at "," because .*`,
		},
		{
			name:      "a clause no list stands before",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree SETTINGS index_granularity = 1 ORDER BY x",
			wantErr: `clickhouse migration replay rejects a SETTINGS list that ends at "ORDER" because the guard reads a list as ` +
				`names, each with an optional = and a literal value, and a list it cannot read to its end can hold a ` +
				`setting it does not see; write each setting as name = value with a literal value, and quote a column ` +
				`or a table called settings in backticks`,
		},
		{
			name:      "a name with no value before a clause no list stands before",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS table_disk PRIMARY KEY x",
			wantErr:   `clickhouse migration replay rejects a SETTINGS list that ends at "PRIMARY" because .*`,
		},
		{
			name:      "an implicit alias called settings",
			statement: "CREATE VIEW ptah_dev.v AS SELECT x FROM ptah_dev.t settings JOIN ptah_dev.u USING x",
			wantErr:   `clickhouse migration replay rejects a SETTINGS list that ends at "ptah_dev" because .*`,
		},
		{
			name:      "on a trusted run",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1 + 1, table_disk = 1",
			trusted:   true,
			wantErr:   `clickhouse migration replay rejects a SETTINGS list that ends at "\+" because .*`,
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

// A list that ends at a clause the server reads after it is read to its end
// and accepted, and so is a list of numbers in each form, a name with no
// value, and a column or a table called settings, which opens no list.
func TestGuardValidate_HappyPathSettingList(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{
			name:      "numbers in each form",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 0x2000, merge_with_ttl_timeout = 1_000, ratio_of_defaults_for_sparse_serialization = 1e-100",
		},
		{name: "a signed infinity", statement: "SET max_threads = 1, max_execution_time = -inf"},
		{name: "a name with no value", statement: "CREATE VIEW ptah_dev.v AS SELECT 1 AS x SETTINGS max_threads, max_block_size = 1"},
		{name: "a comment after SETTINGS", statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1 COMMENT 'c'"},
		{name: "a query after SETTINGS", statement: "CREATE TABLE ptah_dev.t ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1 AS SELECT 1 AS x"},
		{
			name:      "a refreshable view's target after SETTINGS",
			statement: "CREATE MATERIALIZED VIEW ptah_dev.mv REFRESH EVERY 1 HOUR SETTINGS refresh_retries = 1 APPEND TO ptah_dev.t AS SELECT 1 AS x",
		},
		{name: "a parenthesized query after an INSERT's SETTINGS", statement: "INSERT INTO ptah_dev.t SETTINGS max_threads = 1 (SELECT 1)"},
		{name: "a format after an INSERT's SETTINGS", statement: "INSERT INTO ptah_dev.t SETTINGS max_threads = 1 FORMAT CSV\n1\n"},
		{name: "query settings after MODIFY SETTING", statement: "ALTER TABLE ptah_dev.t MODIFY SETTING index_granularity = 1 SETTINGS mutations_sync = 2"},
		{
			name:      "a dictionary's SETTINGS",
			statement: "CREATE DICTIONARY ptah_dev.d (k UInt64, v String) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(format_csv_allow_single_quotes = 0) COMMENT 'c'",
		},
		{
			name:      "a window view's watermark after SETTINGS",
			statement: "CREATE WINDOW VIEW ptah_dev.wv ENGINE = Memory SETTINGS index_granularity = 1 WATERMARK = ASCENDING AS SELECT count() AS c FROM ptah_dev.s GROUP BY tumble(now(), INTERVAL '1' SECOND) AS w_id",
		},
		{
			name:      "a column called settings before another column",
			statement: "CREATE TABLE ptah_dev.users (id UInt64, settings String, x UInt8) ENGINE = MergeTree ORDER BY id",
		},
		{name: "a column called settings added", statement: "ALTER TABLE ptah_dev.users ADD COLUMN settings String, ADD COLUMN y UInt8"},
		{name: "a column called settings updated", statement: "ALTER TABLE ptah_dev.users UPDATE settings = '{}' WHERE id = 1"},
		{name: "a column called settings selected", statement: "CREATE VIEW ptah_dev.v AS SELECT settings FROM ptah_dev.users WHERE settings != ''"},
		{name: "a table called settings", statement: "CREATE TABLE ptah_dev.settings (key String, value String) ENGINE = MergeTree ORDER BY key"},
		{name: "rows into a table called settings", statement: "INSERT INTO ptah_dev.settings (key, value) VALUES ('a', 'b')"},
		{
			name:      "a column called settings as a default",
			statement: "CREATE TABLE ptah_dev.t (settings String, y String DEFAULT settings, z UInt8) ENGINE = MergeTree ORDER BY z",
		},
		{name: "a subquery called settings", statement: "CREATE VIEW ptah_dev.v AS WITH settings AS (SELECT 1 AS x) SELECT x FROM settings"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.IsNil)
		})
	}
}
