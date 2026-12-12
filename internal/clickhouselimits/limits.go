// Package clickhouselimits declares the ClickHouse settings that bound the
// work of a query, with what their values mean and which the dev session of a
// replay may set. Each entry was measured on 26.11.2.4 and 24.10.4.191.
//
// The package imports nothing from Ptah. The replay guard decides a dev
// session's limits with it, and the ClickHouse connector names the limits of a
// URL whose first read fails with it, so both read one list and neither
// imports the other.
package clickhouselimits

import (
	"math/big"
	"slices"
)

// DropSizeSettings are the limits on the size of a dropped table and of a
// dropped partition. A dev database's cleanup lifts both on each DROP it runs
// with the ClickHouse descriptor's Cleanup.DropSettings, which names them, so
// a value the server's configuration sets, which system.settings does not list
// as changed, leaves nothing behind: measured on 26.11 and 24.10, a server
// value of 1 for both fails DROP TABLE ... SYNC of a table with a row with
// code 359, and DROP TABLE, DROP VIEW, DROP DICTIONARY and DROP DATABASE run
// under the clause. A READONLY constraint of the session's settings profile
// that holds a value other than 0, or a MIN constraint above 0, refuses the
// override with code 452 on both lines, and readonly = 1 with code 164.
var DropSizeSettings = []string{"max_table_size_to_drop", "max_partition_size_to_drop"}

// Kind says which way a limit's value is stricter and what its 0 means, or
// that the dev session may not set the limit at all.
type Kind int

const (
	// Refused is a limit the dev session may not set: its entry in [All] says
	// why.
	Refused Kind = iota
	// MaximumLiftedByZero is a maximum that 0 lifts: a statement the limit
	// fails at 1 runs at 0.
	MaximumLiftedByZero
	// MaximumStrictestAtZero is a maximum that 0 sets as strictly as it can be
	// set: a statement the limit fails at 1 fails at 0 too.
	MaximumStrictestAtZero
	// MinimumLiftedByZero is a minimum that 0 lifts.
	MinimumLiftedByZero
)

// Limit is a setting whose breach fails the statement while its overflow mode
// stays throw, the server's default.
type Limit struct {
	// Name is the setting's name as system.settings lists it.
	Name string
	// Kind says what the setting's values mean, or that the dev session may not
	// set it.
	Kind Kind
	// CutBy is the overflow mode that a statement sets to break, or any, to
	// keep what it has when the limit is reached and return success, and is
	// empty where none does.
	CutBy string
}

// Allowed reports whether the dev session may set l where it adds a bound
// ([Limit.AddsABound]).
func (l Limit) Allowed() bool {
	return l.Kind != Refused
}

// AddsABound reports whether value, the session's value of l, bounds the work
// at least as strictly as defaultValue, the server's default: a value that is
// a bound where the default is none, and a bound no looser than the default
// where the default is one. A value or a default that does not read as a
// number adds no bound, and neither does a negative one or any value of a
// [Refused] limit.
func (l Limit) AddsABound(value, defaultValue string) bool {
	given, valueIsNumber := new(big.Rat).SetString(value)
	server, defaultIsNumber := new(big.Rat).SetString(defaultValue)
	if !valueIsNumber || !defaultIsNumber || given.Sign() < 0 {
		return false
	}
	switch l.Kind {
	case MaximumLiftedByZero:
		return given.Sign() > 0 && (server.Sign() <= 0 || given.Cmp(server) <= 0)
	case MaximumStrictestAtZero:
		return given.Cmp(server) <= 0
	case MinimumLiftedByZero:
		return given.Sign() > 0 && (server.Sign() <= 0 || given.Cmp(server) >= 0)
	default:
		return false
	}
}

// All returns every limit, the allowed ones first, in declaration order. The
// slice is a copy.
func All() []Limit {
	return slices.Clone(limits)
}

// Lookup returns the limit named name, and reports whether there is one.
func Lookup(name string) (Limit, bool) {
	at := slices.IndexFunc(limits, func(l Limit) bool { return l.Name == name })
	if at < 0 {
		return Limit{}, false
	}
	return limits[at], true
}

// IsLimit reports whether name is a limit, allowed or [Refused].
func IsLimit(name string) bool {
	_, ok := Lookup(name)
	return ok
}

// limits are the settings that bound the work, with what their values mean.
// Each value of 0 was measured on 26.11.2.4 and 24.10.4.191, with the
// statement that the setting fails at 1, and the code it fails with, in the
// comment. A failed statement writes no row: measured on both lines, codes
// 158, 396, 159, 62 and 164 leave an INSERT's table empty. A limit is allowed
// only where it adds a bound ([Limit.AddsABound]), so a URL cannot lift a
// bound the server sets by default: under max_partitions_per_insert_block = 0
// an INSERT of 150 partitions, which fails with code 252 at the default of
// 100, stores them all.
//
// The limits on a set, a DISTINCT, a sort and a GROUP BY fail a statement that
// sets its max_bytes_before_external_* setting to 1 as they fail one that does
// not, on 26.11, and 24.10 does not know the settings for a set and a
// DISTINCT (code 115). A statement that sets a limit's overflow mode to break
// cuts its own result under the limit, which the replay guard refuses.
var limits = []Limit{
	// The server's default is 0, no limit, so any other value adds one. At 1,
	// or at the value named, each fails the statement named, and at 0 the
	// statement runs. Measured on both lines, a statement that sets the
	// overflow mode named to break stores 65409 of 1000000 rows under
	// max_rows_to_read = 5, 65409 of 100000 under max_bytes_to_read = 1000,
	// none of 3000 rows of sleepEachRow under max_execution_time = 1, and on
	// 24.10 none of 1000 under max_rows_in_distinct = 10, where it stores
	// every row without the limit.
	{"max_memory_usage", MaximumLiftedByZero, ""},                            // groupArray of 3000000 numbers, code 241
	{"max_rows_to_read", MaximumLiftedByZero, "read_overflow_mode"},          // count() over numbers(1000), code 158
	{"max_bytes_to_read", MaximumLiftedByZero, "read_overflow_mode"},         // count() over numbers(1000), code 307
	{"max_rows_in_distinct", MaximumLiftedByZero, "distinct_overflow_mode"},  // DISTINCT of 1000 rows, code 191
	{"max_bytes_in_distinct", MaximumLiftedByZero, "distinct_overflow_mode"}, // DISTINCT of 1000 rows, code 191
	{"max_rows_in_set", MaximumLiftedByZero, "set_overflow_mode"},            // IN over 10 rows, code 191
	{"max_bytes_in_set", MaximumLiftedByZero, "set_overflow_mode"},           // IN over 10 rows, code 191
	{"max_columns_to_read", MaximumLiftedByZero, ""},                         // SELECT of 2 columns, code 161
	{"max_temporary_columns", MaximumLiftedByZero, ""},                       // SELECT of 3 expressions, code 165
	{"max_temporary_non_const_columns", MaximumLiftedByZero, ""},             // SELECT of 3 expressions, code 166
	{"max_execution_time", MaximumLiftedByZero, "timeout_overflow_mode"},     // 3 s of sleepEachRow, code 159
	{"max_estimated_execution_time", MaximumLiftedByZero, ""},                // 4 s of sleepEachRow estimated after 1 s, code 160
	{"max_concurrent_queries_for_user", MaximumLiftedByZero, ""},             // SELECT 1 while the user runs another query, code 202
	{"readonly", MaximumLiftedByZero, ""},                                    // INSERT, code 164 at 1, 2 and 3
	// The speed minimums have one reader, the check that runs once
	// timeout_before_checking_execution_speed has passed, and a value of 1
	// lifts nothing it also decides: measured on both lines, the INSERT that
	// max_estimated_execution_time fails below fails at 1 as at the default.
	{"min_execution_speed", MinimumLiftedByZero, ""},       // 4 s of sleepEachRow at 1e12 rows per second, code 160
	{"min_execution_speed_bytes", MinimumLiftedByZero, ""}, // 4 s of sleepEachRow at 1e15 bytes per second, code 160
	// The server's default is a bound, and 0 lifts it: at 0 a statement over
	// the default runs.
	{"max_partitions_per_insert_block", MaximumLiftedByZero, ""}, // default 100; INSERT of 150 partitions, code 252 at 1 and 100
	{"max_query_size", MaximumLiftedByZero, ""},                  // default 262144; a 300000-byte SELECT, code 62 at the default
	{"max_ast_elements", MaximumLiftedByZero, ""},                // default 50000; an array of 60000 literals, code 168 at the default
	{"max_subquery_depth", MaximumLiftedByZero, ""},              // default 100; 110 nested subqueries, code 162 at the default
	// max_ast_depth and max_parser_depth each refuse 1100 nested calls at
	// their default of 1000 with code 167; at 0 both, the statement passes
	// them and stops at the server's stack limit (code 306). At 1 each fails
	// 5 nested sums, with codes 167 and 306.
	{"max_ast_depth", MaximumLiftedByZero, ""},
	{"max_parser_depth", MaximumLiftedByZero, ""},
	// Default 1000000; at 1 a SELECT the parser backtracks in fails with code
	// 718, and at 0 it runs. A statement past the default was not measured,
	// and a value above 0 is allowed only up to the default, so 0 is refused
	// whether it lifts the limit or not.
	{"max_parser_backtracks", MaximumLiftedByZero, ""},
	// Default 50000000000 bytes; at 1 an ALTER TABLE ... DROP PARTITION of
	// 1000 rows fails with code 359, and at 0 it runs. The cleanup drops whole
	// tables, which this limit does not bound: measured on both lines at 1,
	// 1000, 100000 and 10000000, the 30-table history below leaves nothing.
	{"max_partition_size_to_drop", MaximumLiftedByZero, ""},
	// Default 50000000000 bytes; at 1 a DROP TABLE of a table with a row fails
	// with code 359, and at 0 it runs. A history's own DROP keeps the bound,
	// as in production, and fails loudly at it. Ptah's cleanup and the drop of
	// its revision tables lift it ([DropSizeSettings]), so the limit leaves
	// nothing behind.
	{"max_table_size_to_drop", MaximumLiftedByZero, ""},
	// Default 10 seconds, the delay before two checks that read it
	// differently: at 0 the speed minimums run from the start of a statement,
	// and max_estimated_execution_time does not run at all. Measured on both
	// lines, an INSERT of 1500000 rows under sleepEachRow and
	// max_estimated_execution_time = 12 fails with code 160 and stores no row
	// at the default, at 1, at 0.5 and at 0.000001, and stores every row at 0.
	// The server stores a value under a microsecond as 0.
	{"timeout_before_checking_execution_speed", MaximumLiftedByZero, ""},
	// Default 500000, and 0 is the strictest value: at 0 SELECT 1 fails with
	// code 36 ("Maximum: 0"). Measured on both lines, every statement that
	// expands past the default fails at 0 too: a SELECT, an INSERT ... SELECT,
	// a CREATE VIEW and an ALTER TABLE ... UPDATE of 1000000 nodes. What runs at
	// 0 expands no tree, such as INSERT ... VALUES and DROP, and no other
	// setting's description names this one on either line.
	{"max_expanded_ast_elements", MaximumStrictestAtZero, ""},
	// The limits below are [Refused].
	//
	// The result limits bound only the reads of Ptah itself. Under
	// max_result_rows = 10, and under max_result_bytes = 1000, an INSERT ...
	// SELECT of 100000 rows, one from a subquery, a CTE, a JOIN or an IN, a
	// CREATE ... AS SELECT and an INSERT that feeds a materialized view store
	// every row with result_overflow_mode at throw and at break, on both
	// lines. Ptah's reads of the dev database grow with what the history
	// creates, and fail with code 396 once it applies: a history of 30 tables
	// leaves all 31 objects behind on 24.10 under max_result_rows = 10 and
	// under max_result_bytes = 1000, and a history of 2 tables leaves both on
	// 26.11 under max_result_rows = 1, so the next run refuses a database that
	// is not clean.
	//
	// The sort limits leave the same residue through Ptah's cleanup, which
	// lists the objects with an ORDER BY. Measured on both lines over that
	// 30-table history, each table holding a row: under max_rows_to_sort from 1
	// to 30 and under max_bytes_to_sort = 1 or 1000, Ptah's read of the shadow
	// schema and the cleanup's listing fail with code 396 and all 31 objects
	// stay. A value the default settings profile of the server's users.xml
	// sets is listed as changed, so the session check refuses it too. Every
	// allowed limit was run on both lines over that history at its smallest
	// value and at larger ones, up to 1000 rows or 10000000 bytes: a value low
	// enough fails the run at the connector's first read, the guard's settings
	// read, the clean check, a statement of the history or the shadow read,
	// and the cleanup drops every object, since it reads system tables, which
	// the read limits do not count, max_execution_time does not cut a DROP
	// TABLE ... SYNC, and each DROP lifts the drop sizes.
	{"max_result_rows", Refused, ""},   // SELECT of 100000 rows, code 396
	{"max_result_bytes", Refused, ""},  // SELECT of 100000 rows, code 396
	{"max_rows_to_sort", Refused, ""},  // ORDER BY of 1000 rows, code 396
	{"max_bytes_to_sort", Refused, ""}, // ORDER BY of 1000 rows, code 396
	//
	// A limit that also decides how a statement runs stores other rows under
	// it than under the server's default.
	// Measured on both lines:
	//
	//   - max_memory_usage_for_user is the user memory the
	//     max_bytes_ratio_before_external_* settings of 26.11 take their share
	//     of. An INSERT ... SELECT of groupArray, any and anyLast over 200000
	//     keys of 6000000 rows spills 4 parts under 150000000 and stores other
	//     values than at the default, the same on each run; 24.10 fails it with
	//     code 241. max_memory_usage feeds no ratio: from 200000000 to
	//     1000000000 the INSERT spills nothing and stores the default's values,
	//     and below that it fails with code 241.
	//   - max_rows_in_join and max_bytes_in_join move a JOIN whose statement
	//     sets join_algorithm to auto, partial_merge or grace_hash to the disk
	//     on 24.10 and return success instead of code 191, and on 26.11 one that
	//     sets partial_merge.
	//   - max_rows_to_group_by turns off the top-K heap of 26.11 for GROUP BY
	//     ... LIMIT without ORDER BY: an INSERT of SELECT k, count() ... GROUP
	//     BY k LIMIT 3 stores the keys 0, 1 and 2 at the default and 73035,
	//     88975 and 93014 under 1000000.
	{"max_memory_usage_for_user", Refused, ""},
	{"max_rows_in_join", Refused, ""},
	{"max_bytes_in_join", Refused, ""},
	{"max_rows_to_group_by", Refused, ""},
	// These bound only a distributed query: a leaf's reads and time, and what
	// a query sends to another server.
	{"max_rows_to_read_leaf", Refused, ""},
	{"max_bytes_to_read_leaf", Refused, ""},
	{"max_execution_time_leaf", Refused, ""},
	{"max_rows_to_transfer", Refused, ""},
	{"max_bytes_to_transfer", Refused, ""},
	// These a single server does not breach in a measurement, so what their 0
	// means is not guessed: max_partitions_to_read did not fire on a count(),
	// and a TRUNCATE did not wait for a reading SELECT under
	// lock_acquire_timeout.
	{"max_network_bytes", Refused, ""},
	{"max_temporary_data_on_disk_size_for_user", Refused, ""},
	{"max_temporary_data_on_disk_size_for_query", Refused, ""},
	{"max_partitions_to_read", Refused, ""},
	{"lock_acquire_timeout", Refused, ""},
	// These bound what other sessions do, the server's other users included.
	{"max_concurrent_queries_for_all_users", Refused, ""},
	{"max_sessions_for_user", Refused, ""},
	{"max_memory_usage_for_all_queries", Refused, ""},
	// A speed cap slows a statement down to it, so a statement's own
	// max_execution_time then fails it with code 159, or cuts it to no row
	// with success under timeout_overflow_mode = 'break'. Measured on both
	// lines: under max_execution_speed = 200000 and
	// timeout_before_checking_execution_speed = 0.001, an INSERT ... SELECT of
	// 1000000 rows with max_execution_time = 2 and max_block_size = 1000
	// fails with code 159, and with timeout_overflow_mode = 'break' it runs
	// for 2 s and stores no row. Without the cap it stores every row.
	{"max_execution_speed", Refused, ""},
	{"max_execution_speed_bytes", Refused, ""},
}
