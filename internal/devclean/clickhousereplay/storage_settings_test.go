package clickhousereplay_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// A setting that defines a disk in the statement, of any type, or that names
// a Keeper path or a disk's root is refused by its name, bare or quoted,
// wherever a statement assigns settings: a table's SETTINGS, a view's inner
// engine, a database's SETTINGS, MODIFY SETTING and a session's SET.
func TestGuardValidate_FailurePathExternalStorageSetting(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{
			name: "an inline s3 disk",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS " +
				"disk = disk(type = 's3', endpoint = 'http://127.0.0.1:1/b/', access_key_id = 'a', secret_access_key = 'b')",
			wantErr: `clickhouse migration replay rejects inline disk definition because it gives a table storage .*`,
		},
		{
			name:      "an inline local disk after another setting",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192, disk = disk(type = 'local', path = '/tmp/x/')",
			wantErr:   `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name:      "an inline web disk on a materialized view",
			statement: "CREATE MATERIALIZED VIEW ptah_dev.mv ENGINE = MergeTree ORDER BY x SETTINGS disk = disk(type = 'web', endpoint = 'http://127.0.0.1:1/') AS SELECT 1 AS x",
			wantErr:   `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name:      "an inline disk in MODIFY SETTING",
			statement: "ALTER TABLE ptah_dev.t MODIFY SETTING disk = disk(type = 's3_plain_rewritable', endpoint = 'http://127.0.0.1:1/b/')",
			wantErr:   `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name:      "a zero-copy Keeper path",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS remote_fs_zero_copy_zookeeper_path = '/clickhouse/zero_copy'",
			wantErr:   `clickhouse migration replay rejects remote_fs_zero_copy_zookeeper_path setting because .*`,
		},
		{
			name:      "a zero-copy Keeper path in MODIFY SETTING",
			statement: "ALTER TABLE ptah_dev.t MODIFY SETTING remote_fs_zero_copy_zookeeper_path = '/clickhouse/zero_copy'",
			wantErr:   `clickhouse migration replay rejects remote_fs_zero_copy_zookeeper_path setting because .*`,
		},
		{
			name:      "a zero-copy Keeper path for the session",
			statement: "SET merge_tree_remote_fs_zero_copy_zookeeper_path = '/clickhouse/zero_copy'",
			wantErr:   `clickhouse migration replay rejects remote_fs_zero_copy_zookeeper_path setting because .*`,
		},
		{
			name:      "a table at its disk's root",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS disk = 'web_disk', table_disk = 1",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "a double-quoted inline disk",
			statement: `CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS "disk" = "disk"(type = 'local', path = '/x/')`,
			wantErr:   `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name:      "an inline disk as another setting's value",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = disk(type = 'local', path = '/x/')",
			wantErr:   `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name:      "a double-quoted zero-copy Keeper path",
			statement: `CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS "remote_fs_zero_copy_zookeeper_path" = '/x'`,
			wantErr:   `clickhouse migration replay rejects remote_fs_zero_copy_zookeeper_path setting because .*`,
		},
		{
			name:      "a double-quoted table_disk in MODIFY SETTING",
			statement: `ALTER TABLE ptah_dev.t MODIFY SETTING "table_disk" = 1`,
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "a backquoted table_disk after another setting in MODIFY SETTING",
			statement: "ALTER TABLE ptah_dev.t MODIFY SETTING index_granularity = 8192, `table_disk` = 1",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name: "a table_disk on a window view's inner engine",
			statement: "CREATE WINDOW VIEW ptah_dev.wv INNER ENGINE = MergeTree ORDER BY w SETTINGS table_disk = 1 " +
				"ENGINE = Memory AS SELECT count() AS c, tumbleStart(w_id) AS w FROM ptah_dev.t GROUP BY tumble(now(), INTERVAL '1' SECOND) AS w_id",
			wantErr: `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "an inline disk in a database's SETTINGS",
			statement: "CREATE DATABASE ptah_dev_2 ENGINE = Atomic SETTINGS disk = disk(type = 'local', path = '/x/')",
			wantErr:   `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name:      "an inline disk in a parenthesized settings list",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS (disk = disk(type = 'local', path = '/x/'))",
			wantErr:   `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name:      "an EmbeddedRocksDB directory",
			statement: "CREATE TABLE ptah_dev.r (k UInt64, v String) ENGINE = EmbeddedRocksDB(0, '/tmp/rocks') PRIMARY KEY k",
			wantErr: `clickhouse migration replay rejects EmbeddedRocksDB directory because the table keeps its data in the ` +
				`directory the second argument names, .*`,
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

// A disk or a storage policy the server's configuration declares keeps each
// table under its own path, so the guard accepts it, in a setting and in a
// TTL move. A column that shares a setting's name is not a setting where no
// statement assigns one. A run that trusts its SQL accepts an inline disk too,
// as it accepts an engine that reaches past the dev database.
func TestGuardValidate_HappyPathExternalStorageSetting(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
	}{
		{name: "a storage policy", statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = 's3_policy'"},
		{name: "a configured disk", statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS disk = 'local2'"},
		{
			name: "TTL moves",
			statement: "CREATE TABLE ptah_dev.t (d DateTime, x Int32) ENGINE = MergeTree ORDER BY x " +
				"TTL d + INTERVAL 1 DAY TO DISK 'local2', d + INTERVAL 2 DAY TO VOLUME 'remote' SETTINGS storage_policy = 'tiered'",
		},
		{name: "a storage policy in MODIFY SETTING", statement: "ALTER TABLE ptah_dev.t MODIFY SETTING storage_policy = 'tiered'"},
		{name: "EmbeddedRocksDB with a TTL alone", statement: "CREATE TABLE ptah_dev.r (k UInt64, v String) ENGINE = EmbeddedRocksDB(3600) PRIMARY KEY k"},
		{name: "a column named disk", statement: "CREATE TABLE ptah_dev.t (disk String, x Int32) ENGINE = MergeTree ORDER BY x"},
		{name: "a column named table_disk updated", statement: "ALTER TABLE ptah_dev.volumes UPDATE table_disk = 'hot' WHERE id = 1"},
		{name: "a column named table_disk compared", statement: "ALTER TABLE ptah_dev.volumes DELETE WHERE table_disk = 'x'"},
		{name: "a row of TSV text that reads as a setting", statement: "INSERT INTO ptah_dev.notes FORMAT TSV\nSETTINGS table_disk = 1"},
		{
			name:      "a column named remote_fs_zero_copy_zookeeper_path in a query",
			statement: "INSERT INTO ptah_dev.paths SELECT remote_fs_zero_copy_zookeeper_path = '/x' FROM ptah_dev.src",
		},
		{
			name:      "an inline disk on a trusted run",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS disk = disk(type = 'local', path = '/tmp/x/')",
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

// A setting after a number of any form ClickHouse reads is read as a setting:
// 26.11 and 24.10 read 1e-100, 0x2000, 0b1, 1_000 and 1e9 as one number each,
// and a reader that splits one ends the list at the second piece. Each row is
// a list position and a refused setting after each number.
func TestGuardValidate_FailurePathSettingAfterANumber(t *testing.T) {
	numbers := []string{"1e-100", "0x2000", "0b1", "1_000", "1e9", "1E+3", "-1e-100", "0x1.8p3"}
	positions := []struct {
		name   string
		format string
	}{
		{name: "CREATE", format: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = %s, %s"},
		{name: "MODIFY SETTING", format: "ALTER TABLE ptah_dev.t MODIFY SETTING index_granularity = %s, %s"},
		{name: "SET", format: "SET max_threads = %s, %s"},
	}
	settings := []struct {
		setting   string
		operation string
	}{
		{
			setting:   "disk = disk(type = s3, endpoint = 'http://127.0.0.1:9/b/x/', access_key_id = 'a', secret_access_key = 'b')",
			operation: "inline disk definition",
		},
		{setting: "table_disk = 1", operation: "table_disk setting"},
		{setting: "remote_fs_zero_copy_zookeeper_path = '/clickhouse/zero_copy'", operation: "remote_fs_zero_copy_zookeeper_path setting"},
	}
	for _, position := range positions {
		for _, setting := range settings {
			for _, number := range numbers {
				t.Run(position.name+" "+setting.operation+" after "+number, func(t *testing.T) {
					c := qt.New(t)

					statement := fmt.Sprintf(position.format, number, setting.setting)
					err := clickHouseGuard(c).Validate(statement, replay.Scope{Database: "ptah_dev"})

					c.Assert(err, qt.ErrorIs, replay.ErrRefused)
					c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects `+setting.operation+` because .*`)
				})
			}
		}
	}
}
