package builtin_test

import (
	"regexp"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
)

// storedNullSafeTables are ClickHouse tables that store the null-safe
// comparison in each clause a table evaluates per row. Measured on 24.10.4,
// 25.8.33 and 25.9.7, each is created and then refuses its rows: an INSERT, the
// SELECT of the ALIAS column, or the merge of the TTL ... WHERE fails with
// `Function isNotDistinctFrom can be used only in the JOIN ON section`. 25.10.7
// and 26.11.9 create, fill and read each.
var storedNullSafeTables = []struct {
	name, source, subject, comparison string
}{
	{
		name:       "the sorting key",
		source:     "CREATE TABLE t (id Int32, n Nullable(Int32)) ENGINE = MergeTree ORDER BY (id, n <=> 0);",
		subject:    `the ORDER BY of table "t"`,
		comparison: "<=>",
	},
	{
		name:       "the partition key",
		source:     "CREATE TABLE t (id Int32, n Nullable(Int32)) ENGINE = MergeTree PARTITION BY n IS NOT DISTINCT FROM 0 ORDER BY id;",
		subject:    `the PARTITION BY of table "t"`,
		comparison: "IS NOT DISTINCT FROM",
	},
	{
		name:       "a TTL ... WHERE",
		source:     "CREATE TABLE t (id Int32, n Nullable(Int32), d Date) ENGINE = MergeTree ORDER BY id TTL d + INTERVAL 1 DAY WHERE n <=> 0;",
		subject:    `the TTL of table "t"`,
		comparison: "<=>",
	},
	{
		name:       "a DEFAULT",
		source:     "CREATE TABLE t (id Int32, n Nullable(Int32), d UInt8 DEFAULT n is not distinct from 0) ENGINE = MergeTree ORDER BY id;",
		subject:    `the DEFAULT expression of column "d"`,
		comparison: "is not distinct from",
	},
	{
		name:       "a MATERIALIZED column",
		source:     "CREATE TABLE t (id Int32, n Nullable(Int32), d UInt8 MATERIALIZED isNotDistinctFrom(n, 0)) ENGINE = MergeTree ORDER BY id;",
		subject:    `the MATERIALIZED expression of column "d"`,
		comparison: "isNotDistinctFrom",
	},
	{
		name:       "an ALIAS column",
		source:     "CREATE TABLE t (id Int32, n Nullable(Int32), d UInt8 ALIAS n<=>0) ENGINE = MergeTree ORDER BY id;",
		subject:    `the ALIAS expression of column "d"`,
		comparison: "<=>",
	},
	{
		name:       "a CHECK",
		source:     "CREATE TABLE t (id Int32, n Nullable(Int32), CONSTRAINT c CHECK n <=> n) ENGINE = MergeTree ORDER BY id;",
		subject:    `the CHECK "c" of table "t"`,
		comparison: "<=>",
	},
	{
		name:       "a skipping index",
		source:     "CREATE TABLE t (id Int32, n Nullable(Int32), INDEX i n <=> 0 TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY id;",
		subject:    `the key of index "i" on table "t"`,
		comparison: "<=>",
	},
}

// storedNullSafeRefusal is the refusal for a subject and a comparison, as the
// ClickHouse renderer writes it below 25.10.
func storedNullSafeRefusal(subject, comparison string) string {
	return "unsupported feature: ClickHouse: " + subject + " holds the null-safe comparison " + comparison +
		", which ClickHouse 25.10 and newer evaluate outside JOIN ON; an older server accepts the statement and then " +
		"refuses every row with `Function isNotDistinctFrom can be used only in the JOIN ON section`. This run " +
		"plans for a release before 25.10: for a server on 25.10 or newer, name its version with --server-version " +
		"or plan against the server itself; on an older server, write the comparison with ifNull or isNull"
}

// TestRenderStoredNullSafeComparison_HappyPath renders every table on
// ClickHouse2510, the preset of 25.10 and newer, with the comparison as
// written.
func TestRenderStoredNullSafeComparison_HappyPath(t *testing.T) {
	for _, table := range storedNullSafeTables {
		t.Run(table.name, func(t *testing.T) {
			c := qt.New(t)
			database, _, err := sqlschema.ReadWith(t.Context(), []byte(table.source), platform.ClickHouse, nil,
				sqlschema.Options{Owners: builtintest.Runtime().SQL()})
			c.Assert(err, qt.IsNil)

			statements, err := builtin.GetOrderedCreateStatementsWithCapabilities(&database, platform.ClickHouse, capability.ClickHouse2510())

			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(statements, ""), qt.Contains, table.comparison)
		})
	}
}

// TestRenderStoredNullSafeComparison_FailurePath refuses every table on the
// two presets below 25.10, ClickHouse24 being also what an offline render
// reads when no server version is named. The refusal names the clause and the
// comparison as written, and nothing is rendered.
func TestRenderStoredNullSafeComparison_FailurePath(t *testing.T) {
	presets := []struct {
		name string
		caps capability.Capabilities
	}{
		{name: "ClickHouse24", caps: capability.ClickHouse24()},
		{name: "ClickHouse2411", caps: capability.ClickHouse2411()},
	}
	for _, preset := range presets {
		for _, table := range storedNullSafeTables {
			t.Run(preset.name+"/"+table.name, func(t *testing.T) {
				c := qt.New(t)
				database, _, err := sqlschema.ReadWith(t.Context(), []byte(table.source), platform.ClickHouse, nil,
					sqlschema.Options{Owners: builtintest.Runtime().SQL()})
				c.Assert(err, qt.IsNil)

				statements, err := builtin.GetOrderedCreateStatementsWithCapabilities(&database, platform.ClickHouse, preset.caps)

				c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
				c.Assert(err, qt.ErrorMatches, `(?s).*`+regexp.QuoteMeta(storedNullSafeRefusal(table.subject, table.comparison)))
				c.Assert(statements, qt.IsNil)
			})
		}
	}
}

// TestRenderStoredNullSafeComparison_NotAComparison renders, on the preset an
// offline render reads, text that only looks like the comparison: <=> inside a
// string literal and inside a comment, `< = >` with spaces, which is no
// operator, and a column named isNotDistinctFrom that is not called.
func TestRenderStoredNullSafeComparison_NotAComparison(t *testing.T) {
	tests := []struct{ name, source, want string }{
		{
			name:   "a string literal",
			source: "CREATE TABLE t (id Int32, s String DEFAULT 'a <=> b IS NOT DISTINCT FROM c') ENGINE = MergeTree ORDER BY id;",
			want:   "'a <=> b IS NOT DISTINCT FROM c'",
		},
		{
			name:   "a column named like the function",
			source: "CREATE TABLE t (id Int32, isNotDistinctFrom UInt8, d UInt8 DEFAULT isNotDistinctFrom + 1) ENGINE = MergeTree ORDER BY id;",
			want:   "DEFAULT isNotDistinctFrom + 1",
		},
		{
			name:   "a comparison IS DISTINCT FROM",
			source: "CREATE TABLE t (id Int32, n Nullable(Int32), d UInt8 DEFAULT n IS DISTINCT FROM 0) ENGINE = MergeTree ORDER BY id;",
			want:   "IS DISTINCT FROM",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database, _, err := sqlschema.ReadWith(t.Context(), []byte(test.source), platform.ClickHouse, nil,
				sqlschema.Options{Owners: builtintest.Runtime().SQL()})
			c.Assert(err, qt.IsNil)

			statements, err := builtin.GetOrderedCreateStatementsWithCapabilities(&database, platform.ClickHouse, capability.ClickHouse24())

			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(statements, ""), qt.Contains, test.want)
		})
	}
}

// TestRenderStoredNullSafeComparison_OtherDialects renders the comparison in a
// CHECK on the PostgreSQL and MySQL default presets: the key holds there, and
// the refusal belongs to the ClickHouse renderer alone.
func TestRenderStoredNullSafeComparison_OtherDialects(t *testing.T) {
	tests := []struct{ name, dialect, source, want string }{
		{
			name: "postgres", dialect: platform.Postgres,
			source: "CREATE TABLE t (id int PRIMARY KEY, n int, CONSTRAINT c CHECK (n IS NOT DISTINCT FROM 0));",
			want:   "IS NOT DISTINCT FROM",
		},
		{
			name: "mysql", dialect: platform.MySQL,
			source: "CREATE TABLE t (id int PRIMARY KEY, n int, CONSTRAINT c CHECK (n <=> 0));",
			want:   "<=>",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database, _, err := sqlschema.ReadWith(t.Context(), []byte(test.source), test.dialect, nil,
				sqlschema.Options{Owners: builtintest.Runtime().SQL()})
			c.Assert(err, qt.IsNil)

			statements, err := builtin.GetOrderedCreateStatements(&database, test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(statements, ""), qt.Contains, test.want)
		})
	}
}
