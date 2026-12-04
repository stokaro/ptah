package chsql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/clickhouse/internal/chsql"
)

// TestSameTTL compares declared TTL rules with the spelling
// system.tables.engine_full reports for them. Each stored spelling is what
// ClickHouse 24.10 or 26.11 printed for the declared one; the rules that
// differ keep apart, and a rule the reading does not take compares by tokens.
func TestSameTTL(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		stored   string
		want     bool
	}{
		{name: "an INTERVAL", declared: "toDateTime(v) + INTERVAL 1 DAY", stored: "toDateTime(v) + toIntervalDay(1)", want: true},
		{name: "an INTERVAL with its unit in the string", declared: "e + INTERVAL '2 day'", stored: "e + toIntervalDay(2)", want: true},
		{name: "a DELETE the server drops", declared: "d + interval 3 month DELETE", stored: "d + toIntervalMonth(3)", want: true},
		{
			name:     "two rules as 26.11 stores them",
			declared: "d + INTERVAL (1 + 1) HOUR, d + INTERVAL 2 WEEK DELETE WHERE v > '2020-01-01'",
			stored:   "d + toIntervalHour((1 + 1)), d + toIntervalWeek(2) WHERE v > '2020-01-01'",
			want:     true,
		},
		{
			name:     "two rules as 24.10 stores them",
			declared: "d + INTERVAL (1 + 1) HOUR, d + INTERVAL 2 WEEK DELETE WHERE v > '2020-01-01'",
			stored:   "d + toIntervalHour(1 + 1), d + toIntervalWeek(2) WHERE v > '2020-01-01'",
			want:     true,
		},
		{name: "a group 24.10 drops", declared: "(d + toIntervalDay(1))", stored: "d + toIntervalDay(1)", want: true},
		{name: "a chain the server groups", declared: "d + INTERVAL 1 SECOND + INTERVAL 30 MINUTE", stored: "(d + toIntervalSecond(1)) + toIntervalMinute(30)", want: true},
		{
			name:     "conditions the server groups",
			declared: "d + INTERVAL 1 DAY DELETE WHERE x = 1 OR y = 2 AND z = 3, d + INTERVAL 2 DAY WHERE x BETWEEN 1 AND 3",
			stored:   "d + toIntervalDay(1) WHERE (x = 1) OR ((y = 2) AND (z = 3)), d + toIntervalDay(2) WHERE (x >= 1) AND (x <= 3)",
			want:     true,
		},
		{name: "a quoted name", declared: "`d` + INTERVAL 1 DAY", stored: "d + toIntervalDay(1)", want: true},
		{name: "a rule compared by tokens", declared: "d + toIntervalDay(3) TO DISK 'default'", stored: "d + toIntervalDay(3) TO DISK 'default'", want: true},
		{name: "no rules", declared: "", stored: "", want: true},
		{name: "another unit", declared: "d + INTERVAL 1 DAY", stored: "d + toIntervalHour(1)", want: false},
		{name: "another amount", declared: "d + INTERVAL 2 DAY", stored: "d + toIntervalDay(1)", want: false},
		{name: "another condition", declared: "d + INTERVAL 1 DAY WHERE x = 1", stored: "d + toIntervalDay(1) WHERE x = 2", want: false},
		{name: "a condition removed", declared: "d + INTERVAL 1 DAY", stored: "d + toIntervalDay(1) WHERE x = 1", want: false},
		{
			name:     "a grouping that changes the condition",
			declared: "d + INTERVAL 1 DAY WHERE (x = 1 OR y = 2) AND z = 3",
			stored:   "d + toIntervalDay(1) WHERE (x = 1) OR ((y = 2) AND (z = 3))",
			want:     false,
		},
		{name: "a rule added", declared: "d + INTERVAL 1 DAY, d + INTERVAL 2 DAY", stored: "d + toIntervalDay(1)", want: false},
		{name: "rules in another order", declared: "d + INTERVAL 1 DAY, d + INTERVAL 2 DAY", stored: "d + toIntervalDay(2), d + toIntervalDay(1)", want: false},
		{name: "the rules removed", declared: "", stored: "d + toIntervalDay(1)", want: false},
		{name: "another action", declared: "d + INTERVAL 3 DAY", stored: "d + toIntervalDay(3) TO DISK 'default'", want: false},
		// The reading takes no action but DELETE, so the two spellings of
		// one rule compare by tokens and differ.
		{name: "an action in two spellings", declared: "d + INTERVAL 3 DAY TO DISK 'default'", stored: "d + toIntervalDay(3) TO DISK 'default'", want: false},
		// The server prints a column named where bare, which ends no
		// expression the reading can take.
		{name: "a column named where", declared: "`where` + INTERVAL 1 DAY", stored: "where + toIntervalDay(1)", want: false},
		{name: "DELETE twice", declared: "d + INTERVAL 1 DAY DELETE DELETE", stored: "d + toIntervalDay(1)", want: false},
		{name: "WHERE without a condition", declared: "d + INTERVAL 1 DAY WHERE", stored: "d + toIntervalDay(1)", want: false},
		{name: "an empty rule", declared: "d + INTERVAL 1 DAY,", stored: "d + toIntervalDay(1)", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chsql.SameTTL(test.declared, test.stored), qt.Equals, test.want)
			c.Assert(chsql.SameTTL(test.stored, test.declared), qt.Equals, test.want)
		})
	}
}

// TestSameTable_TTLSpelling compares a table whose TTL the server stores in
// its own spelling with the declaration. The comparator, the planner's check
// of the declared table against the one it projects, and the validation all
// read the same answer: no clause changed.
func TestSameTable_TTLSpelling(t *testing.T) {
	c := qt.New(t)
	stored := &chschema.ObservedTable{Engine: "MergeTree", OrderBy: "id", PrimaryKey: "id", TTL: "(d + toIntervalSecond(1)) + toIntervalMinute(30)"}
	declared := &chschema.ObservedTable{Engine: "MergeTree", OrderBy: "id", PrimaryKey: "id", TTL: "d + INTERVAL 1 SECOND + INTERVAL 30 MINUTE DELETE"}

	c.Assert(chsql.Changed(stored, declared), qt.HasLen, 0)
	c.Assert(chsql.SameTable(declared, stored), qt.IsTrue)
	err := chsql.ValidateStorageChange(&chdiff.Table{Before: stored, After: declared.Desired()})
	c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
	c.Assert(err, qt.ErrorMatches, `.*ClickHouse storage operands contain no change`)
}
