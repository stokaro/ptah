package clickhousereplay_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// A setting that defines a disk in the statement, of any type, or that names
// a Keeper path or a disk's root is refused by its name, bare or quoted,
// wherever the statement holds it: a table's SETTINGS, a view's inner engine,
// a database's SETTINGS, a projection's and a dictionary's, MODIFY SETTING and
// a session's SET, after any clause and any other setting, and in a list the
// server refuses as well.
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
			name:      "an inline local disk after ORDER BY a column called key",
			statement: "CREATE TABLE ptah_dev.events (key UInt64) ENGINE = MergeTree ORDER BY key SETTINGS disk = disk(type = local, path = '/tmp/x/')",
			wantErr:   `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name:      "an inline disk after a bare name",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS ratio_of_defaults_for_sparse_serialization, disk = disk(type = local, path = '/tmp/x/')",
			wantErr:   `clickhouse migration replay rejects inline disk definition because .*`,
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
		{
			name:      "an inline disk after a parenthesized setting",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS (index_granularity = 1), disk = disk(type = local, path = '/tmp/x/')",
			wantErr:   `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name:      "an inline disk in parentheses after a value",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1 (disk = disk(type = local, path = '/tmp/x/'))",
			wantErr:   `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name:      "an inline disk after an expression",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1 + 1, disk = disk(type = local, path = '/tmp/x/')",
			wantErr:   `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name:      "a table_disk after a cast",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = '1'::UInt64, table_disk = 1",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "a table_disk after a value with no comma",
			statement: "ALTER TABLE ptah_dev.t MODIFY SETTING index_granularity = 1 table_disk = 1",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "a table_disk in parentheses after a comma",
			statement: "SET max_threads = 1, (merge_tree_table_disk = 1)",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "a table_disk with no value before a clause no list stands before",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS table_disk PRIMARY KEY x",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "a double-quoted inline disk with escapes",
			statement: `CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS "di\x73k" = "di\x73k"(type = local, path = '/tmp/x/')`,
			wantErr:   `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name:      "a backquoted table_disk with an escape",
			statement: "ALTER TABLE ptah_dev.t MODIFY SETTING `table\\x5fdisk` = 1",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "an inline disk in typographic quotes",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS \u201cdisk\u201d = \u201cdisk\u201d(type = local, path = '/tmp/x/')",
			wantErr:   `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name:      "a table_disk in typographic quotes",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS \u201ctable_disk\u201d = 1",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "an inline disk after a comment",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS disk = disk /* local */ (type = local, path = '/tmp/x/')",
			wantErr:   `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name:      "a table_disk set with a double equals sign",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS disk = 'web_disk', table_disk == 1",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name: "an inline disk in a projection's settings",
			statement: "ALTER TABLE ptah_dev.t ADD PROJECTION p (SELECT x ORDER BY x) " +
				"WITH SETTINGS (index_granularity = 1, disk = disk(type = local, path = '/tmp/x/'))",
			wantErr: `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name: "an inline disk in a dictionary's settings",
			statement: "CREATE DICTIONARY ptah_dev.d (k UInt64, v String) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0) " +
				"SETTINGS(disk = disk(type = local, path = '/tmp/x/'))",
			wantErr: `clickhouse migration replay rejects inline disk definition because .*`,
		},
		{
			name:      "an inline disk in an INSERT's settings",
			statement: "INSERT INTO ptah_dev.t SETTINGS disk = disk(type = local, path = '/tmp/x/') VALUES (1)",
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
// TTL move. A column that shares a setting's name is not a setting where the
// token after it makes it part of an expression, and a string literal is not a
// name. A run that trusts its SQL accepts an inline disk and a column the scan
// reads as a setting too, as it accepts an engine that reaches past the dev
// database.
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
		{name: "a column named table_disk selected", statement: "INSERT INTO ptah_dev.paths SELECT table_disk FROM ptah_dev.src"},
		{name: "a column named table_disk compared with IN", statement: "ALTER TABLE ptah_dev.volumes DELETE WHERE table_disk IN ('x', 'y')"},
		{name: "a column named table_disk compared with NOT IN", statement: "ALTER TABLE ptah_dev.volumes DELETE WHERE table_disk NOT IN ('x')"},
		{name: "a column named table_disk compared with !=", statement: "ALTER TABLE ptah_dev.volumes DELETE WHERE table_disk != 'x'"},
		{name: "a column named table_disk compared with <=", statement: "ALTER TABLE ptah_dev.volumes DELETE WHERE table_disk <= 1"},
		{name: "a column named table_disk cast", statement: "INSERT INTO ptah_dev.paths SELECT table_disk::String FROM ptah_dev.src"},
		{name: "a column named table_disk tested for NULL", statement: "ALTER TABLE ptah_dev.volumes DELETE WHERE table_disk IS NULL AND id = 1"},
		{
			name:      "a column named remote_fs_zero_copy_zookeeper_path matched",
			statement: "INSERT INTO ptah_dev.paths SELECT x FROM ptah_dev.src WHERE remote_fs_zero_copy_zookeeper_path LIKE '/x%'",
		},
		{name: "a setting's name in a string literal", statement: "ALTER TABLE ptah_dev.s DELETE WHERE 'table_disk' = name"},
		{name: "a row of TSV text that reads as a setting", statement: "INSERT INTO ptah_dev.notes FORMAT TSV\nnote SETTINGS table_disk = 1"},
		{
			name:      "a configured disk after numbers",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS ratio_of_defaults_for_sparse_serialization = 1e-100, index_granularity = 0x2000, merge_with_ttl_timeout = 1_000, disk = 'local2'",
		},
		{
			name:      "a configured disk after a fraction with no leading digit",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS ratio_of_defaults_for_sparse_serialization = .5, disk = 'local2'",
		},
		{
			name:      "an inline disk on a trusted run",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS disk = disk(type = 'local', path = '/tmp/x/')",
			trusted:   true,
		},
		{
			name:      "a column named table_disk updated on a trusted run",
			statement: "ALTER TABLE ptah_dev.volumes UPDATE table_disk = 'hot' WHERE id = 1",
			trusted:   true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := typedSessionGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.IsNil)
		})
	}
}

// A setting after a number of any form ClickHouse reads is refused: 26.11 and
// 24.10 read 1e-100, 0x2000, 0b1, 1_000, .5 and 1e9 as one number each, and
// the lexer splits some of them, which the scan does not depend on. Each row
// is a list position and a refused setting after each value.
func TestGuardValidate_FailurePathSettingAfterANumber(t *testing.T) {
	numbers := []string{"1e-100", "0x2000", "0b1", "1_000", "1e9", "1E+3", "-1e-100", "0x1.8p3", ".5", "-inf"}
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

// 26.11 reads a setting written with no value as set to true, at the end of a
// list, before a comma and before a clause, so a storage setting's name is
// refused with no equals sign after it too.
func TestGuardValidate_FailurePathBareStorageSetting(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{
			name:      "table_disk at the end of a table's settings",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS disk = 'web_disk', table_disk",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "table_disk before another setting",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS table_disk, index_granularity = 8192",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "table_disk before a comment",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS table_disk COMMENT 'c'",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "a zero-copy Keeper path with no value",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS remote_fs_zero_copy_zookeeper_path",
			wantErr:   `clickhouse migration replay rejects remote_fs_zero_copy_zookeeper_path setting because .*`,
		},
		{
			name:      "table_disk in MODIFY SETTING",
			statement: "ALTER TABLE ptah_dev.t MODIFY SETTING table_disk",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "table_disk in a database's settings",
			statement: "CREATE DATABASE ptah_dev_2 ENGINE = Atomic SETTINGS table_disk",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "table_disk for the session",
			statement: "SET merge_tree_table_disk",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "a zero-copy Keeper path for the session after another setting",
			statement: "SET max_threads, merge_tree_remote_fs_zero_copy_zookeeper_path",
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

// A clause that ends in a column the settings follow, whatever the column is
// called, leaves the settings refused: measured on 26.11 and 24.10, `ORDER BY
// key SETTINGS disk = disk(...)` creates the table, and a word such as key,
// ttl, view, alias or where is a column name there. Each row is a clause, a
// column and a refused setting after them.
func TestGuardValidate_FailurePathSettingAfterAKeywordColumn(t *testing.T) {
	clauses := []string{"ORDER BY %[1]s", "ORDER BY %[1]s PRIMARY KEY %[1]s", "ORDER BY %[1]s SAMPLE BY %[1]s", "ORDER BY d TTL %[1]s"}
	columns := []string{"key", "ttl", "view", "alias", "where"}
	settings := []struct {
		setting   string
		operation string
	}{
		{setting: "disk = disk(type = local, path = '/tmp/x/')", operation: "inline disk definition"},
		{setting: "table_disk = 1", operation: "table_disk setting"},
		{setting: "remote_fs_zero_copy_zookeeper_path = '/x'", operation: "remote_fs_zero_copy_zookeeper_path setting"},
	}
	for _, clause := range clauses {
		for _, column := range columns {
			for _, setting := range settings {
				t.Run(fmt.Sprintf(clause, column)+" "+setting.operation, func(t *testing.T) {
					c := qt.New(t)

					statement := fmt.Sprintf("CREATE TABLE ptah_dev.t (d DateTime, %[1]s UInt64) ENGINE = MergeTree ", column) +
						fmt.Sprintf(clause, column) + " SETTINGS " + setting.setting
					err := clickHouseGuard(c).Validate(statement, replay.Scope{Database: "ptah_dev"})

					c.Assert(err, qt.ErrorIs, replay.ErrRefused)
					c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects `+setting.operation+` because .*`)
				})
			}
		}
	}
}

// A table, a view or a dictionary named disk or table_disk is not a setting:
// after a dot or after TABLE, INTO, EXISTS, VIEW, DICTIONARY or TO the name
// is the object's, in the statement as written and in the server's reading of
// it, which on 26.11 prints an ALTER's actions in parentheses after the
// table's name.
func TestGuardValidate_HappyPathTableNamedLikeAStorageSetting(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "CREATE TABLE", statement: "CREATE TABLE disk (ts DateTime, free UInt64) ENGINE = MergeTree ORDER BY ts"},
		{name: "CREATE TABLE qualified", statement: "CREATE TABLE ptah_dev.disk (ts DateTime, free UInt64) ENGINE = MergeTree ORDER BY ts"},
		{name: "CREATE TABLE in backticks", statement: "CREATE TABLE `disk` (ts DateTime, free UInt64) ENGINE = MergeTree ORDER BY ts"},
		{name: "CREATE TABLE IF NOT EXISTS", statement: "CREATE TABLE IF NOT EXISTS disk (ts DateTime, free UInt64) ENGINE = MergeTree ORDER BY ts"},
		{name: "INSERT INTO VALUES", statement: "INSERT INTO disk (ts, free) VALUES (now(), 1)"},
		{name: "INSERT INTO SELECT qualified", statement: "INSERT INTO ptah_dev.disk (ts, free) SELECT now(), 1"},
		{name: "ALTER TABLE as 26.11 prints it", statement: "ALTER TABLE disk\n    (ADD COLUMN `x` UInt8)"},
		{name: "CREATE VIEW", statement: "CREATE VIEW disk (ts DateTime) AS SELECT ts FROM ptah_dev.metrics"},
		{
			name:      "CREATE MATERIALIZED VIEW TO",
			statement: "CREATE MATERIALIZED VIEW ptah_dev.disk_mv TO disk (ts DateTime, free UInt64) AS SELECT ts, free FROM ptah_dev.metrics",
		},
		{
			name:      "CREATE DICTIONARY",
			statement: "CREATE DICTIONARY disk (k UInt64, v String) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0)",
		},
		{name: "a table named table_disk", statement: "CREATE TABLE table_disk (ts DateTime) ENGINE = MergeTree ORDER BY ts"},
		{name: "rows into a table named table_disk", statement: "INSERT INTO ptah_dev.table_disk (ts) VALUES (now())"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.IsNil)
		})
	}
}

// Only a bare word and a dot put a name in an object's place. A disk call
// after any other token is refused, a quoted word included.
func TestGuardValidate_FailurePathDiskCallAfterAnotherWord(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "after FROM", statement: "INSERT INTO ptah_dev.t SELECT * FROM disk(type = local, path = '/tmp/x/')"},
		{
			name:      "after a quoted TABLE",
			statement: "CREATE TABLE ptah_dev.t (x Int32) ENGINE = MergeTree ORDER BY x SETTINGS disk = `TABLE` disk(type = local, path = '/tmp/x/')",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects inline disk definition because .*`)
		})
	}
}

// A column named like a storage setting is read as the setting unless the
// token after it makes it part of an expression ([isColumnFollower] in the
// package): a comparison other than =, an arithmetic operator, ||, a
// subscript, a cast, ? or one of the words of IN, LIKE, BETWEEN, IS, AND, OR,
// GLOBAL and FROM. Every other token leaves it the setting. The guard refuses
// it there rather than read which list it stands in; a run that trusts its SQL
// replays it.
func TestGuardValidate_FailurePathStorageSettingNameAsAColumn(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{
			name:      "declared",
			statement: "CREATE TABLE ptah_dev.volumes (id UInt64, table_disk String) ENGINE = MergeTree ORDER BY id",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "updated",
			statement: "ALTER TABLE ptah_dev.volumes UPDATE table_disk = 'hot' WHERE id = 1",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "compared with an equals sign",
			statement: "ALTER TABLE ptah_dev.volumes DELETE WHERE table_disk = 'x'",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "selected before another column",
			statement: "INSERT INTO ptah_dev.paths SELECT remote_fs_zero_copy_zookeeper_path, x FROM ptah_dev.src",
			wantErr:   `clickhouse migration replay rejects remote_fs_zero_copy_zookeeper_path setting because .*`,
		},
		{
			name:      "before a closing parenthesis",
			statement: "CREATE TABLE ptah_dev.volumes (id UInt64, d String) ENGINE = MergeTree ORDER BY (id, table_disk)",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "at the end of the statement",
			statement: "CREATE TABLE ptah_dev.volumes (id UInt64, d String) ENGINE = MergeTree ORDER BY table_disk",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "before AS",
			statement: "INSERT INTO ptah_dev.paths SELECT table_disk AS d FROM ptah_dev.src",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "before DESC",
			statement: "CREATE TABLE ptah_dev.volumes (id UInt64, d String) ENGINE = MergeTree ORDER BY table_disk DESC",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "before a dot",
			statement: "INSERT INTO ptah_dev.paths SELECT table_disk.1 FROM ptah_dev.src",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
		},
		{
			name:      "a table read after FROM",
			statement: "INSERT INTO ptah_dev.paths SELECT d FROM table_disk",
			wantErr:   `clickhouse migration replay rejects table_disk setting because .*`,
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
