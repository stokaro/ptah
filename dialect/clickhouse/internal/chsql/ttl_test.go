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
// ClickHouse 24.10, 26.3 or 26.11 printed for the declared one; the rules that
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
		{name: "a rule written as stored", declared: "d + toIntervalDay(3) TO DISK 'default'", stored: "d + toIntervalDay(3) TO DISK 'default'", want: true},
		{name: "TO DISK after an INTERVAL", declared: "d + INTERVAL 3 DAY TO DISK 'default'", stored: "d + toIntervalDay(3) TO DISK 'default'", want: true},
		{name: "TO VOLUME in lower case", declared: "d + INTERVAL 3 DAY to volume 'default'", stored: "d + toIntervalDay(3) TO VOLUME 'default'", want: true},
		{name: "RECOMPRESS", declared: "d + INTERVAL 1 DAY RECOMPRESS CODEC(ZSTD(3))", stored: "d + toIntervalDay(1) RECOMPRESS CODEC(ZSTD(3))", want: true},
		// ClickHouse 26.11 takes the codec name in lower case, and 24.10
		// refuses it.
		{name: "RECOMPRESS in lower case", declared: "d + INTERVAL 3 DAY recompress codec( zstd(3) )", stored: "d + toIntervalDay(3) RECOMPRESS CODEC(zstd(3))", want: true},
		{
			name:     "GROUP BY with SET",
			declared: "d + INTERVAL 1 MONTH GROUP BY id SET x = max(x), y = min(y + 1 * 2)",
			stored:   "d + toIntervalMonth(1) GROUP BY id SET x = max(x), y = min(y + (1 * 2))",
			want:     true,
		},
		{name: "GROUP BY in lower case", declared: "d + INTERVAL 1 MONTH group by id set x = max(x + 1)", stored: "d + toIntervalMonth(1) GROUP BY id SET x = max(x + 1)", want: true},
		{name: "GROUP BY two keys", declared: "d + INTERVAL 1 MONTH GROUP BY id,d SET x = sum(x)", stored: "d + toIntervalMonth(1) GROUP BY id, d SET x = sum(x)", want: true},
		{name: "GROUP BY without SET", declared: "d + INTERVAL 1 MONTH GROUP BY id", stored: "d + toIntervalMonth(1) GROUP BY id", want: true},
		// ClickHouse 26.11 keeps GROUP BY (id) as written.
		{name: "a GROUP BY key in a group as 24.10 stores it", declared: "d + INTERVAL 1 MONTH GROUP BY (id) SET x = max(x)", stored: "d + toIntervalMonth(1) GROUP BY id SET x = max(x)", want: true},
		// ClickHouse 26.11 keeps x = (max(x) + 1) as written.
		{name: "a SET expression in a group as 24.10 stores it", declared: "d + INTERVAL 1 MONTH GROUP BY id SET x = (max(x) + 1)", stored: "d + toIntervalMonth(1) GROUP BY id SET x = max(x) + 1", want: true},
		// ClickHouse 26.11 keeps the outer parentheses of the second
		// assignment.
		{
			name:     "a second SET expression of AND as 24.10 stores it",
			declared: "d + INTERVAL 1 MONTH GROUP BY id SET x = max(x), y = (min(y) > 0 AND max(y) > 0)",
			stored:   "d + toIntervalMonth(1) GROUP BY id SET x = max(x), y = (min(y) > 0) AND (max(y) > 0)",
			want:     true,
		},
		{
			name:     "a SET expression of AND",
			declared: "d + INTERVAL 1 MONTH GROUP BY id SET y = min(y) > 0 AND max(y) > 0",
			stored:   "d + toIntervalMonth(1) GROUP BY id SET y = (min(y) > 0) AND (max(y) > 0)",
			want:     true,
		},
		// ClickHouse 26.11 keeps GROUP BY (id) as written.
		{name: "a GROUP BY key in a group without SET", declared: "d + INTERVAL 1 MONTH GROUP BY (id)", stored: "d + toIntervalMonth(1) GROUP BY id", want: true},
		{name: "a SET expression the server groups", declared: "d + INTERVAL 1 MONTH GROUP BY `id` SET `x` = max(x) * 2 + 1", stored: "d + toIntervalMonth(1) GROUP BY id SET x = (max(x) * 2) + 1", want: true},
		{
			name:     "four actions as 26.11 stores them",
			declared: "d + INTERVAL 1 DAY to disk 'default', d + INTERVAL 2 DAY to volume 'default', d + INTERVAL 3 DAY recompress codec(zstd(3)), d + INTERVAL 4 DAY DELETE",
			stored:   "d + toIntervalDay(1) TO DISK 'default', d + toIntervalDay(2) TO VOLUME 'default', d + toIntervalDay(3) RECOMPRESS CODEC(zstd(3)), d + toIntervalDay(4)",
			want:     true,
		},
		{
			name:     "a rule after the SET of a GROUP BY",
			declared: "d + INTERVAL 1 MONTH GROUP BY id SET x = max(x), d + INTERVAL 2 MONTH DELETE",
			stored:   "d + toIntervalMonth(1) GROUP BY id SET x = max(x), d + toIntervalMonth(2)",
			want:     true,
		},
		{
			name:     "a GROUP BY after a rule",
			declared: "d + INTERVAL 2 MONTH DELETE, d + INTERVAL 1 MONTH GROUP BY id, d SET x = max(x), `y` = min(y)",
			stored:   "d + toIntervalMonth(2), d + toIntervalMonth(1) GROUP BY id, d SET x = max(x), y = min(y)",
			want:     true,
		},
		{name: "an INTERVAL string of two amounts", declared: "d + INTERVAL '1 day 2 hour' TO DISK 'default'", stored: "d + (toIntervalDay(1), toIntervalHour(2)) TO DISK 'default'", want: true},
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
		{name: "another disk", declared: "d + INTERVAL 3 DAY TO DISK 'a'", stored: "d + toIntervalDay(3) TO DISK 'b'", want: false},
		{name: "a disk and a volume", declared: "d + INTERVAL 3 DAY TO DISK 'default'", stored: "d + toIntervalDay(3) TO VOLUME 'default'", want: false},
		{name: "a disk named in another case", declared: "d + INTERVAL 3 DAY TO DISK 'Default'", stored: "d + toIntervalDay(3) TO DISK 'default'", want: false},
		{name: "a disk and DELETE", declared: "d + INTERVAL 3 DAY DELETE", stored: "d + toIntervalDay(3) TO DISK 'default'", want: false},
		{name: "another codec level", declared: "d + INTERVAL 1 DAY RECOMPRESS CODEC(ZSTD(3))", stored: "d + toIntervalDay(1) RECOMPRESS CODEC(ZSTD(1))", want: false},
		{name: "a codec named in another case", declared: "d + INTERVAL 1 DAY RECOMPRESS CODEC(zstd(3))", stored: "d + toIntervalDay(1) RECOMPRESS CODEC(ZSTD(3))", want: false},
		{name: "another GROUP BY key", declared: "d + INTERVAL 1 MONTH GROUP BY id", stored: "d + toIntervalMonth(1) GROUP BY d", want: false},
		// ClickHouse 26.11 takes GROUP BY (id, d) as one key, a tuple, which
		// 24.10 refuses.
		{name: "a tuple key and two keys", declared: "d + INTERVAL 1 MONTH GROUP BY (id, d)", stored: "d + toIntervalMonth(1) GROUP BY id, d", want: false},
		{name: "another SET expression", declared: "d + INTERVAL 1 MONTH GROUP BY id SET x = max(x)", stored: "d + toIntervalMonth(1) GROUP BY id SET x = min(x)", want: false},
		{name: "another SET column", declared: "d + INTERVAL 1 MONTH GROUP BY id SET x = max(x)", stored: "d + toIntervalMonth(1) GROUP BY id SET y = max(x)", want: false},
		{name: "SET removed", declared: "d + INTERVAL 1 MONTH GROUP BY id SET x = max(x)", stored: "d + toIntervalMonth(1) GROUP BY id", want: false},
		// The server takes a destination in single quotes only.
		{name: "a destination in double quotes", declared: "d + INTERVAL 3 DAY TO DISK \"default\"", stored: "d + toIntervalDay(3) TO DISK 'default'", want: false},
		{name: "a destination without its name", declared: "d + INTERVAL 3 DAY TO DISK", stored: "d + toIntervalDay(3) TO DISK", want: false},
		{name: "WHERE after a destination", declared: "d + INTERVAL 3 DAY TO DISK 'default' WHERE x = 1", stored: "d + toIntervalDay(3) TO DISK 'default' WHERE x = 1", want: false},
		{name: "RECOMPRESS without a codec", declared: "d + INTERVAL 1 DAY RECOMPRESS CODEC", stored: "d + toIntervalDay(1) RECOMPRESS CODEC", want: false},
		{name: "GROUP BY without a key", declared: "d + INTERVAL 1 MONTH GROUP BY SET x = max(x)", stored: "d + toIntervalMonth(1) GROUP BY SET x = max(x)", want: false},
		{name: "SET without an assignment", declared: "d + INTERVAL 1 MONTH GROUP BY id SET", stored: "d + toIntervalMonth(1) GROUP BY id SET", want: false},
		// The server reads the comma after a GROUP BY key as the start of
		// another key, and refuses the DELETE after it.
		{name: "a rule after a GROUP BY key", declared: "d + INTERVAL 1 MONTH GROUP BY id, d + INTERVAL 2 MONTH DELETE", stored: "d + toIntervalMonth(1) GROUP BY id, d + toIntervalMonth(2)", want: false},
		{name: "an assignment of another SET", declared: "d + INTERVAL 1 MONTH GROUP BY id SET x = max(x), y = min(y)", stored: "d + toIntervalMonth(1) GROUP BY id SET x = max(x), z = min(y)", want: false},
		{name: "an assignment to an expression", declared: "d + INTERVAL 1 MONTH GROUP BY id SET x + 0 = max(x)", stored: "d + toIntervalMonth(1) GROUP BY id SET x = 0 = max(x)", want: false},
		{name: "an assignment without a column", declared: "d + INTERVAL 1 MONTH GROUP BY id SET = max(x)", stored: "d + toIntervalMonth(1) GROUP BY id SET = max(x)", want: false},
		// The server prints a column named where bare, which ends no
		// expression the reading can take.
		{name: "a column named where", declared: "`where` + INTERVAL 1 DAY", stored: "where + toIntervalDay(1)", want: false},
		{name: "a word other than WHERE after DELETE", declared: "d + INTERVAL 1 DAY DELETE AND x = 1", stored: "d + toIntervalDay(1) WHERE x = 1", want: false},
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

// TestTTLKeepsRows keeps apart the TTL rules that only move or recompress rows
// from those that delete them or merge them into one. A rule whose action the
// reading does not find counts as one that deletes, and so does a TTL that
// holds no rule.
func TestTTLKeepsRows(t *testing.T) {
	tests := []struct {
		name string
		ttl  string
		want bool
	}{
		{name: "a move to a disk", ttl: "d + toIntervalDay(3) TO DISK 'cold'", want: true},
		{name: "a move to a volume in lower case", ttl: "d + INTERVAL 3 DAY to volume 'cold'", want: true},
		{name: "a recompression", ttl: "d + toIntervalDay(1) RECOMPRESS CODEC(ZSTD(3))", want: true},
		{name: "a move and a recompression", ttl: "d + toIntervalDay(1) RECOMPRESS CODEC(ZSTD(3)), d + toIntervalDay(7) TO VOLUME 'cold'", want: true},
		{name: "a rule that names no action", ttl: "d + toIntervalDay(30)", want: false},
		{name: "DELETE", ttl: "d + INTERVAL 30 DAY DELETE", want: false},
		{name: "a condition", ttl: "d + toIntervalDay(30) WHERE v = 1", want: false},
		{name: "GROUP BY", ttl: "d + toIntervalMonth(1) GROUP BY id SET x = max(x)", want: false},
		{name: "a move beside a rule that deletes", ttl: "d + toIntervalDay(7) TO VOLUME 'cold', d + toIntervalDay(30)", want: false},
		{name: "TO inside a call", ttl: "toDateTime(d) + toIntervalDay(1)", want: false},
		{name: "no rule", ttl: "", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chsql.TTLKeepsRows(test.ttl), qt.Equals, test.want)
		})
	}
}
