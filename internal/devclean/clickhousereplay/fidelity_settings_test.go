package clickhousereplay_test

import (
	"fmt"
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// A session that sets a setting under which a statement succeeds while the
// server drops, defers or skips its work is refused on every run, a run that
// trusts its SQL included, before the type rule reads it: the dev URL or a
// settings profile sets it, not the history. Each row's value is the one
// measured to do it.
func TestSessionGuardValidateSession_FailurePathFidelitySetting(t *testing.T) {
	tests := []struct {
		name        string
		settingType string
		value       string
		effect      string
	}{
		{name: "wait_for_async_insert", settingType: "Bool", value: "0", effect: `INSERT returns before the server parses or writes its rows: `},
		{name: "input_format_allow_errors_num", settingType: "UInt64", value: "100", effect: `INSERT drops up to that many rows it cannot parse: `},
		{name: "input_format_allow_errors_ratio", settingType: "Float", value: "0.5", effect: `INSERT drops up to that share of rows `},
		{name: "input_format_csv_use_default_on_bad_values", settingType: "Bool", value: "1", effect: `a CSV value that does not parse is stored as the column's default`},
		{name: "input_format_csv_skip_first_lines", settingType: "UInt64", value: "1", effect: `INSERT drops that many lines at the start of its CSV rows`},
		{name: "input_format_tsv_skip_first_lines", settingType: "UInt64", value: "2", effect: `INSERT drops that many lines at the start of its TSV rows`},
		{name: "format_regexp_skip_unmatched", settingType: "Bool", value: "1", effect: `INSERT ... FORMAT Regexp drops a line `},
		{name: "input_format_ipv4_default_on_conversion_error", settingType: "Bool", value: "1", effect: `a row of VALUES stores 0.0.0.0 `},
		{name: "input_format_ipv6_default_on_conversion_error", settingType: "Bool", value: "1", effect: `a row of VALUES stores :: `},
		{name: "cast_ipv4_ipv6_default_on_conversion_error", settingType: "Bool", value: "1", effect: `CAST of a value that does not parse `},
		{name: "materialized_views_ignore_errors", settingType: "Bool", value: "1", effect: `INSERT succeeds when a materialized view on the table fails`},
		{name: "ignore_materialized_views_with_dropped_target_table", settingType: "Bool", value: "1", effect: `INSERT skips a materialized view `},
		{name: "materialize_skip_indexes_on_insert", settingType: "Bool", value: "0", effect: `INSERT builds no data skipping index`},
		{name: "exclude_materialize_skip_indexes_on_insert", settingType: "String", value: "i", effect: `INSERT builds none of the data skipping indexes it names`},
		{name: "alter_sync", settingType: "UInt64", value: "0", effect: `ALTER returns before its mutation runs: `},
		{name: "replication_alter_partitions_sync", settingType: "UInt64", value: "0", effect: `ALTER returns before its mutation runs: `},
		{name: "lightweight_deletes_sync", settingType: "UInt64", value: "0", effect: `DELETE FROM returns before its mutation runs: `},
		{name: "skip_unavailable_shards", settingType: "Bool", value: "1", effect: `a read of a shard the server cannot reach returns no rows `},
		{name: "insert_deduplication_token", settingType: "String", value: "k", effect: `every INSERT of the session carries the same token, `},
		{name: "distributed_ddl_task_timeout", settingType: "Int64", value: "0", effect: `an ON CLUSTER statement returns before a host runs it, `},
		{name: "distributed_ddl_output_mode", settingType: "DistributedDDLOutputMode", value: "never_throw", effect: `an ON CLUSTER statement that fails on a host returns success, `},
		{name: "ignore_drop_queries_probability", settingType: "Float", value: "1", effect: `DROP TABLE returns success and leaves the table`},
		{name: "create_index_ignore_unique", settingType: "Bool", value: "1", effect: `CREATE UNIQUE INDEX, which fails with code 48 otherwise, `},
		{name: "compatibility_ignore_auto_increment_in_create_table", settingType: "Bool", value: "1", effect: `CREATE TABLE drops AUTO_INCREMENT, `},
	}
	for _, trusted := range []bool{false, true} {
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s trusted=%t", test.name, trusted), func(t *testing.T) {
				c := qt.New(t)
				server := printingServer{sent: new([]string), changed: [][3]string{{test.name, test.settingType, test.value}}}

				err := validateSession(c, server, replay.Scope{Database: "ptah_dev", TrustedSQL: trusted})

				c.Assert(err, qt.ErrorMatches, fmt.Sprintf(`the dev session sets %s to "%s", which the dev URL's query string or a `+
					`settings profile of the connection's user sets, not the history: %s.*; a replay under it reports success `+
					`for work the server drops, defers or skips, so it does not show what the history does; remove the `+
					`setting from the URL or the profile`, test.name, regexp.QuoteMeta(test.value), regexp.QuoteMeta(test.effect)))
				c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			})
		}
	}
}

// A listed setting set to a value that leaves the work done is accepted, as
// are the settings the measurement left out: under them a failing statement
// still fails, or the server still does every part of the work.
func TestSessionGuardValidateSession_HappyPathFidelitySetting(t *testing.T) {
	tests := []struct {
		name    string
		changed [3]string
		trusted bool
	}{
		{name: "waiting for an async insert", changed: [3]string{"wait_for_async_insert", "Bool", "1"}},
		{name: "async inserts that wait", changed: [3]string{"async_insert", "Bool", "1"}},
		{name: "no errors allowed", changed: [3]string{"input_format_allow_errors_num", "UInt64", "0"}},
		{name: "no share of errors allowed", changed: [3]string{"input_format_allow_errors_ratio", "Float", "0"}},
		{name: "skip indexes built on insert", changed: [3]string{"materialize_skip_indexes_on_insert", "Bool", "1"}},
		{name: "an ALTER that waits for every replica", changed: [3]string{"alter_sync", "UInt64", "2"}},
		{name: "a DELETE that waits for its replica", changed: [3]string{"lightweight_deletes_sync", "UInt64", "1"}},
		{name: "an ON CLUSTER timeout", changed: [3]string{"distributed_ddl_task_timeout", "Int64", "60"}},
		{name: "an ON CLUSTER output that throws", changed: [3]string{"distributed_ddl_output_mode", "DistributedDDLOutputMode", "throw"}},
		{name: "no drop ignored", changed: [3]string{"ignore_drop_queries_probability", "Float", "0"}},
		{name: "a partition count that warns", changed: [3]string{"throw_on_max_partitions_per_insert_block", "Bool", "0"}},
		{name: "an empty insert that succeeds", changed: [3]string{"throw_if_no_data_to_insert", "Bool", "0"}},
		{name: "no deduplication token on a trusted run", changed: [3]string{"insert_deduplication_token", "String", ""}, trusted: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := printingServer{sent: new([]string), changed: [][3]string{test.changed}}

			err := validateSession(c, server, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.IsNil)
		})
	}
}
