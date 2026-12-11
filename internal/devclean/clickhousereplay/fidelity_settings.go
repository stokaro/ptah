package clickhousereplay

import (
	"strconv"
	"strings"
)

// A setting of the dev URL's query string or of a settings profile of the
// connection's user is not part of the history: production runs the history
// under its own settings. Some settings let a statement succeed while the
// server drops, defers or skips the work it asks for, so a replay under them
// reports success for a history that fails as written. [fidelitySettings]
// lists them, each with the value that does it, and [refuseChangedSettings]
// refuses a session that sets one on every run, a run that trusts its SQL
// included. A history that writes one in its own SET or SETTINGS keeps it:
// that is the author's statement, and production runs it the same way.
//
// Each entry names the statement measured on stock 26.11 and 24.10 servers,
// which fails or waits under the server's default and returns success under
// the value. Measured and left out, because the statement still fails, the
// server still does every part of the work, or the effect needs more than
// one host:
//
//   - async_insert = 1 alone: with wait_for_async_insert = 1, the default, a
//     failing row fails the INSERT with code 395 on both lines;
//   - async_insert_deduplicate = 1: on 26.11 the default already drops a
//     second identical INSERT into a replicated table;
//   - throw_on_max_partitions_per_insert_block = 0,
//     throw_if_no_data_to_insert = 0 and the *_skip_trailing_empty_lines
//     settings: the statement succeeds, and every row is written, as under a
//     raised limit, which the URL may set;
//   - input_format_ipv4_default_on_conversion_error in CSV and TSV rows, and
//     input_format_json_throw_on_bad_escape_sequence = 0 with \q: no change;
//   - skip_unavailable_shards = 1 on 26.11, where a read whose only shard is
//     unreachable still fails, and the distributed_ddl_output_mode values
//     none, null_status_on_timeout and throw_only_active, which still fail a
//     statement that fails on the one host of the cluster.
//
// The overflow modes other than throw, which cut a read short, are refused
// on every run by the rule for a SET of them ([readSettingAssignment]).

// fidelitySetting is a setting that lets a statement succeed while the server
// drops, defers or skips its work.
type fidelitySetting struct {
	// refused reports the values, as system.settings lists them, that do it.
	refused func(value string) bool
	// effect says what the server does under such a value.
	effect string
}

// isTrue reports a boolean set to true.
func isTrue(value string) bool { return value == "1" || strings.EqualFold(value, "true") }

// isFalse reports a boolean set to false.
func isFalse(value string) bool { return value == "0" || strings.EqualFold(value, "false") }

// isZero reports a number that is 0, or that does not parse.
func isZero(value string) bool {
	number, err := strconv.ParseFloat(value, 64)
	return err != nil || number == 0
}

// isNonZero reports a number that is not 0, or that does not parse.
func isNonZero(value string) bool {
	number, err := strconv.ParseFloat(value, 64)
	return err != nil || number != 0
}

// isNonEmpty reports a text that is not empty.
func isNonEmpty(value string) bool { return value != "" }

// alterSyncEffect is what alter_sync = 0 does, under either of its names.
const alterSyncEffect = "ALTER returns before its mutation runs: ALTER TABLE ... MODIFY COLUMN of a String holding 'x' " +
	"to UInt64, which fails with code 341, returns success"

// fidelitySettings are the settings, by the name system.settings lists, that
// let a statement succeed while the server drops, defers or skips its work.
// The statement named in each effect was measured on both lines unless the
// entry says otherwise.
var fidelitySettings = map[string]fidelitySetting{
	// On 26.11 async_insert is on by default, so the setting alone does it;
	// on 24.10 it does it together with async_insert = 1.
	"wait_for_async_insert": {refused: isFalse, effect: "INSERT returns before the server parses or writes its rows: " +
		"INSERT ... VALUES (1, toString(throwIf(1, 'x'))) returns success and stores nothing"},
	"input_format_allow_errors_num": {refused: isNonZero, effect: "INSERT drops up to that many rows it cannot parse: " +
		"a CSV row whose number reads x is dropped and the rest stored"},
	"input_format_allow_errors_ratio": {refused: isNonZero, effect: "INSERT drops up to that share of rows it cannot " +
		"parse: a CSV row whose number reads x is dropped and the rest stored"},
	"input_format_csv_use_default_on_bad_values": {refused: isTrue, effect: "a CSV value that does not parse is " +
		"stored as the column's default: x in a UInt64 column is stored as 0"},
	"input_format_csv_skip_first_lines": {refused: isNonZero, effect: "INSERT drops that many lines at the start of " +
		"its CSV rows"},
	"input_format_tsv_skip_first_lines": {refused: isNonZero, effect: "INSERT drops that many lines at the start of " +
		"its TSV rows"},
	"format_regexp_skip_unmatched": {refused: isTrue, effect: "INSERT ... FORMAT Regexp drops a line the expression " +
		"does not match, which fails it with code 117 otherwise"},
	"input_format_ipv4_default_on_conversion_error": {refused: isTrue, effect: "a row of VALUES stores 0.0.0.0 for " +
		"an IPv4 value that does not parse, which fails the INSERT with code 675 otherwise"},
	"input_format_ipv6_default_on_conversion_error": {refused: isTrue, effect: "a row of VALUES stores :: for an " +
		"IPv6 value that does not parse, which fails the INSERT with code 676 otherwise"},
	"cast_ipv4_ipv6_default_on_conversion_error": {refused: isTrue, effect: "CAST of a value that does not parse to " +
		"IPv4 or IPv6 returns 0.0.0.0 or ::, which fails with code 675 or 676 otherwise"},
	"materialized_views_ignore_errors": {refused: isTrue, effect: "INSERT succeeds when a materialized view on the " +
		"table fails, and the view's target misses the rows"},
	"ignore_materialized_views_with_dropped_target_table": {refused: isTrue, effect: "INSERT skips a materialized " +
		"view whose target table is gone, which fails it with code 60 otherwise"},
	"materialize_skip_indexes_on_insert": {refused: isFalse, effect: "INSERT builds no data skipping index, so an " +
		"index expression that fails, such as a throwIf, fails nothing"},
	// 26.11 only.
	"exclude_materialize_skip_indexes_on_insert": {refused: isNonEmpty, effect: "INSERT builds none of the data " +
		"skipping indexes it names, so an index expression that fails, such as a throwIf, fails nothing"},
	"alter_sync":                        {refused: isZero, effect: alterSyncEffect},
	"replication_alter_partitions_sync": {refused: isZero, effect: alterSyncEffect},
	"lightweight_deletes_sync": {refused: isZero, effect: "DELETE FROM returns before its mutation runs: a DELETE " +
		"whose condition fails with code 341 returns success"},
	// 24.10: a read through a table that declares the columns of
	// remote('127.0.0.1:9', system.one) returns no row instead of code 279.
	"skip_unavailable_shards": {refused: isTrue, effect: "a read of a shard the server cannot reach returns no " +
		"rows instead of failing"},
	// Measured on 26.11 with ReplicatedMergeTree.
	"insert_deduplication_token": {refused: isNonEmpty, effect: "every INSERT of the session carries the same " +
		"token, and a replicated table drops each one after the first as a duplicate"},
	// Measured on 26.11 with Keeper, on the cluster of the server alone.
	"distributed_ddl_task_timeout": {refused: isZero, effect: "an ON CLUSTER statement returns before a host runs " +
		"it, so one that fails with code 60 returns success"},
	"distributed_ddl_output_mode": {
		refused: func(value string) bool { return strings.EqualFold(value, "never_throw") },
		effect:  "an ON CLUSTER statement that fails on a host returns success, the error in a row of its result",
	},
	"ignore_drop_queries_probability": {refused: isNonZero, effect: "DROP TABLE returns success and leaves the " +
		"table, with that probability"},
	"create_index_ignore_unique": {refused: isTrue, effect: "CREATE UNIQUE INDEX, which fails with code 48 " +
		"otherwise, creates an index that is not unique"},
	"compatibility_ignore_auto_increment_in_create_table": {refused: isTrue, effect: "CREATE TABLE drops " +
		"AUTO_INCREMENT, which fails it with code 62 otherwise, and creates the column without it"},
}
