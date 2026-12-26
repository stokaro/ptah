package atlasscript_test

import (
	"context"
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasscript"
	"ptah.run/internal/connector/sqliteconnect"
)

// sqliteOptions runs a loop as the compatibility command does on SQLite.
func sqliteOptions() atlasscript.RunOptions {
	return atlasscript.RunOptions{Now: fixedClock(), Driver: sqliteconnect.Service{}, MaxBatches: 20}
}

// walkScript visits keys one row per page and counts each visit on the row its
// cursor names.
const walkScript = `
script "loop" "walk" {
  iterator "keyset" {
    cursor {
      k = %[1]s
    }
    init {
      sql = "SELECT k FROM t ORDER BY k LIMIT 1"
    }
    next {
      sql  = "SELECT k FROM t WHERE k > ? ORDER BY k LIMIT 1"
      args = [cursor.k]
    }
  }
  do {
    exec "visit" {
      sql         = "UPDATE t SET seen = seen + 1 WHERE k = ?"
      args        = [iterator.keyset.cursor.k]
      expect_rows = 1
    }
    exec "batch" {
      sql         = "UPDATE t SET seen = seen + 10 WHERE k = ?"
      args        = [(iterator.keyset.batch[self.index - self.index].k)]
      expect_rows = 1
    }
  }
}
`

// A cursor column passed to a placeholder compares equal to the row it was read
// from: each row is visited once, and the body changes it.
func TestRunLoop_ACursorColumnComparesEqualToItsRow(t *testing.T) {
	tests := []struct {
		name     string
		column   string
		declared string
		values   string
	}{
		{
			name: "a datetime stored with a space", column: "DATETIME", declared: "string",
			values: "('2024-01-01 01:00:00'), ('2024-01-01 02:00:00'), ('2024-01-02 00:00:00')",
		},
		{
			name: "a timestamp stored with a fraction and a zone", column: "TIMESTAMP", declared: "string",
			values: "('2024-01-01 01:00:00.5+02:00'), ('2024-01-01 02:00:00.25+02:00')",
		},
		{
			name: "a date", column: "DATE", declared: "string",
			values: "('2024-01-01'), ('2024-01-02')",
		},
		{
			name: "a unix time in a datetime column", column: "DATETIME", declared: "int",
			values: "(1700000000), (1700000001)",
		},
		{
			name: "a decimal beyond a float64", column: "TEXT", declared: "number",
			values: "('12345678901234567.0001'), ('12345678901234567.0002'), ('12345678901234567.0003')",
		},
		{
			name: "an unsigned key beyond int64", column: "TEXT", declared: "int",
			values: "('18446744073709551001'), ('18446744073709551002')",
		},
		{
			// e followed by a combining acute accent, which cty composes.
			name: "a decomposed text key", column: "TEXT", declared: "string",
			values: "('e' || char(769)), ('e' || char(769) || '2'), ('f')",
		},
		{
			name: "bytes that are not UTF-8", column: "BLOB", declared: "string",
			values: "(x'ff01'), (x'ff02')",
		},
		{
			name: "text holding a number", column: "TEXT", declared: "int",
			values: "('007'), ('008')",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := openWith(c,
				fmt.Sprintf("CREATE TABLE t (k %s PRIMARY KEY, seen INTEGER NOT NULL DEFAULT 0)", test.column),
				"INSERT INTO t (k) VALUES "+test.values,
			)
			total := column(c, db, "SELECT count(*) FROM t")[0]
			scripts := parse(c, fmt.Sprintf(walkScript, test.declared))

			outcome, err := atlasscript.RunLoop(context.Background(), db, scripts[0], sqliteOptions())

			c.Assert(err, qt.IsNil)
			c.Assert(outcome.Rows, qt.Equals, int(total))
			c.Assert(column(c, db, "SELECT count(*) FROM t WHERE seen = 11"), qt.DeepEquals, []int64{total})
		})
	}
}

// The reproduction from stokaro/ptah#8402. The iterator selects the three rows
// before 03:30, so the body removes those and no other.
func TestRunLoop_APurgeRemovesOnlyTheRowsItSelected(t *testing.T) {
	c := qt.New(t)
	db := openWith(c,
		"CREATE TABLE ev (id INTEGER PRIMARY KEY, created_at datetime)",
		`INSERT INTO ev VALUES (1, '2024-01-01 01:00:00'), (2, '2024-01-01 02:00:00'),
		 (3, '2024-01-01 03:00:00'), (4, '2024-01-01 04:00:00'),
		 (5, '2024-01-01 05:00:00'), (6, '2024-01-02 00:00:00')`,
	)
	scripts := parse(c, `
script "loop" "purge" {
  iterator "keyset" {
    cursor { created_at = string }
    init { sql = "SELECT created_at FROM ev WHERE created_at < '2024-01-01 03:30:00' ORDER BY created_at LIMIT 2;" }
    next {
      sql  = "SELECT created_at FROM ev WHERE created_at < '2024-01-01 03:30:00' AND created_at > ? ORDER BY created_at LIMIT 2 -- the next page"
      args = [cursor.created_at]
    }
  }
  do {
    exec "del" {
      sql  = "DELETE FROM ev WHERE created_at <= ?"
      args = [iterator.keyset.cursor.created_at]
    }
  }
}
`)

	outcome, err := atlasscript.RunLoop(context.Background(), db, scripts[0], sqliteOptions())

	c.Assert(err, qt.IsNil)
	c.Assert(outcome.Rows, qt.Equals, 3)
	c.Assert(column(c, db, "SELECT id FROM ev ORDER BY id"), qt.DeepEquals, []int64{4, 5, 6})
}

// A page read as stored keeps the order the iterator's query gave it, so the
// cursor is still the last row of the page.
func TestRunLoop_AStoredDatePageKeepsItsOrder(t *testing.T) {
	c := qt.New(t)
	db := openWith(c,
		"CREATE TABLE t (d DATE PRIMARY KEY, seen INTEGER NOT NULL DEFAULT 0)",
		"INSERT INTO t (d) VALUES ('2024-01-03'), ('2024-01-01'), ('2024-01-05'), ('2024-01-02'), ('2024-01-04')",
	)
	scripts := parse(c, `
script "loop" "walk" {
  iterator "keyset" {
    cursor { d = string }
    init { sql = "WITH page AS (SELECT d FROM t) SELECT d, d AS again FROM page ORDER BY d DESC LIMIT 2" }
    next {
      sql  = "SELECT d, d AS again FROM t WHERE d < ? ORDER BY d DESC LIMIT 2"
      args = [cursor.d]
    }
  }
  do {
    exec "visit" {
      sql  = "UPDATE t SET seen = seen + 1 WHERE d IN (SELECT value FROM json_each(?))"
      args = [jsonencode(iterator.keyset.batch[*].d)]
    }
  }
}
`)

	outcome, err := atlasscript.RunLoop(context.Background(), db, scripts[0], sqliteOptions())

	c.Assert(err, qt.IsNil)
	c.Assert(outcome.Batches, qt.Equals, 3)
	c.Assert(column(c, db, "SELECT seen FROM t ORDER BY d"), qt.DeepEquals, []int64{1, 1, 1, 1, 1})
}

// Counting a page reads none of its values, so text an expression would change
// does not stop it.
func TestRunLoop_CountingAPageAcceptsAnyText(t *testing.T) {
	c := qt.New(t)
	db := openWith(c,
		"CREATE TABLE t (k TEXT PRIMARY KEY, seen INTEGER NOT NULL DEFAULT 0)",
		"INSERT INTO t (k) VALUES ('e' || char(769))",
	)
	scripts := parse(c, `
script "loop" "count" {
  iterator "keyset" {
    cursor { k = string }
    init { sql = "SELECT k FROM t ORDER BY k LIMIT 1" }
    next {
      sql  = "SELECT k FROM t WHERE k > ? ORDER BY k LIMIT 1"
      args = [cursor.k]
    }
  }
  do {
    exec "count" {
      sql  = "UPDATE t SET seen = ? + ?"
      args = [length(iterator.keyset.batch), length(iterator.keyset.batch[*].k)]
    }
  }
}
`)

	_, err := atlasscript.RunLoop(context.Background(), db, scripts[0], sqliteOptions())

	c.Assert(err, qt.IsNil)
	c.Assert(column(c, db, "SELECT seen FROM t"), qt.DeepEquals, []int64{2})
}

// An expression over a value it would change stops the loop before the body
// runs: the step before the refused one changes nothing.
func TestRunLoop_RefusesAnExpressionThatWouldChangeAValue(t *testing.T) {
	tests := []struct {
		name     string
		column   string
		declared string
		value    string
		element  string
		refusal  string
	}{
		{
			name: "decomposed text through jsonencode", column: "TEXT", declared: "string",
			value: "'e' || char(769)", element: "jsonencode(iterator.keyset.batch[*].k)",
			refusal: `it holds text that is not in Unicode Normalization Form C`,
		},
		{
			name: "decomposed text in a template", column: "TEXT", declared: "string",
			value: "'e' || char(769)", element: `"key-${iterator.keyset.cursor.k}"`,
			refusal: `it holds text that is not in Unicode Normalization Form C`,
		},
		{
			name: "bytes that are not UTF-8", column: "BLOB", declared: "string",
			value: "x'ff01'", element: "jsonencode(iterator.keyset.cursor)",
			refusal: `it holds bytes that are not UTF-8 text`,
		},
		{
			name: "arithmetic on a decimal beyond a float64", column: "TEXT", declared: "number",
			value: "'12345678901234567.0001'", element: "iterator.keyset.cursor.k + 1",
			refusal: `column "k" cannot be bound exactly: the number .* cannot be bound exactly`,
		},
		{
			name: "a decimal longer than an expression keeps", column: "TEXT", declared: "number",
			value:   "'1.' || printf('%.200d', 1)",
			element: "jsonencode(iterator.keyset.cursor.k)",
			refusal: `it holds a number with more digits than an expression keeps`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := openWith(c,
				fmt.Sprintf("CREATE TABLE t (k %s PRIMARY KEY, seen INTEGER NOT NULL DEFAULT 0)", test.column),
				fmt.Sprintf("INSERT INTO t (k) VALUES (%s)", test.value),
			)
			scripts := parse(c, fmt.Sprintf(`
script "loop" "walk" {
  iterator "keyset" {
    cursor { k = %s }
    init { sql = "SELECT k FROM t ORDER BY k LIMIT 1" }
    next {
      sql  = "SELECT k FROM t WHERE k > ? ORDER BY k LIMIT 1"
      args = [cursor.k]
    }
  }
  do {
    exec "first" { sql = "UPDATE t SET seen = 1" }
    exec "second" {
      sql  = "UPDATE t SET seen = 2 WHERE ? IS NOT NULL"
      args = [%s]
    }
  }
}
`, test.declared, test.element))

			_, err := atlasscript.RunLoop(context.Background(), db, scripts[0], sqliteOptions())

			c.Assert(err, qt.ErrorMatches, `loop "walk" batch 1: exec "second" .*`+test.refusal+`.*`)
			c.Assert(column(c, db, "SELECT seen FROM t"), qt.DeepEquals, []int64{0})
		})
	}
}

// The next query's elements are checked before the body runs too: a body that
// ran would be committed by the time the next page is read.
func TestRunLoop_RefusesANextElementBeforeTheBodyRuns(t *testing.T) {
	tests := []struct {
		name     string
		value    string
		declared string
		element  string
	}{
		{name: "decomposed text in a template", value: "'e' || char(769)", declared: "string", element: `"${cursor.k}x"`},
		{name: "arithmetic on a wide decimal", value: "'12345678901234567.0001'", declared: "number", element: "cursor.k + 1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := openWith(c,
				"CREATE TABLE t (k TEXT PRIMARY KEY, seen INTEGER NOT NULL DEFAULT 0)",
				fmt.Sprintf("INSERT INTO t (k) VALUES (%s)", test.value),
			)
			scripts := parse(c, fmt.Sprintf(`
script "loop" "walk" {
  iterator "keyset" {
    cursor { k = %s }
    init { sql = "SELECT k FROM t ORDER BY k LIMIT 1" }
    next {
      sql  = "SELECT k FROM t WHERE k > ? ORDER BY k LIMIT 1"
      args = [%s]
    }
  }
  do {
    exec "first" { sql = "UPDATE t SET seen = 1" }
  }
}
`, test.declared, test.element))

			_, err := atlasscript.RunLoop(context.Background(), db, scripts[0], sqliteOptions())

			c.Assert(err, qt.ErrorMatches, `loop "walk" batch 1: iterator .*column "k" cannot be bound exactly: .*`)
			c.Assert(column(c, db, "SELECT seen FROM t"), qt.DeepEquals, []int64{0})
		})
	}
}

// A condition that stops the loop still stops it before a later step's element
// is judged for anything but exactness.
func TestRunLoop_AFalseConditionStopsBeforeALaterElementFails(t *testing.T) {
	c := qt.New(t)
	db := openWith(c,
		"CREATE TABLE t (k INTEGER PRIMARY KEY, seen INTEGER NOT NULL DEFAULT 0)",
		"INSERT INTO t (k) VALUES (1)",
	)
	scripts := parse(c, `
script "loop" "walk" {
  iterator "keyset" {
    cursor { k = int }
    init { sql = "SELECT k FROM t ORDER BY k LIMIT 2" }
    next {
      sql  = "SELECT k FROM t WHERE k > ? ORDER BY k LIMIT 2"
      args = [cursor.k]
    }
  }
  do {
    condition "two" {
      sql  = "SELECT ? > 1"
      args = [length(iterator.keyset.batch)]
    }
    exec "second" {
      sql  = "UPDATE t SET seen = 1 WHERE k = ?"
      args = [iterator.keyset.batch[self.index + 1].k]
    }
  }
}
`)

	_, err := atlasscript.RunLoop(context.Background(), db, scripts[0], sqliteOptions())

	c.Assert(err, qt.ErrorIs, atlasscript.ErrConditionFalse)
}

// A number an expression computes from values a driver holds is bound: a
// fraction as the nearest float64.
func TestRunLoop_AComputedNumberIsBound(t *testing.T) {
	tests := []struct {
		name     string
		column   string
		value    string
		declared string
		element  string
		stored   string
	}{
		{
			name: "a fraction", column: "REAL", value: "0.1", declared: "number",
			element: "iterator.keyset.cursor.k + 0.2", stored: "0.3",
		},
		{
			name: "a whole number", column: "INTEGER", value: "41", declared: "int",
			element: `"${iterator.keyset.cursor.k + 1}"`, stored: "42",
		},
		{
			name: "a sum of exact decimals", column: "TEXT", value: "'10.5'", declared: "number",
			element: "iterator.keyset.cursor.k + 1", stored: "11.5",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := openWith(c,
				fmt.Sprintf("CREATE TABLE t (k %s PRIMARY KEY)", test.column),
				fmt.Sprintf("INSERT INTO t (k) VALUES (%s)", test.value),
				"CREATE TABLE out (v TEXT)",
			)
			scripts := parse(c, fmt.Sprintf(`
script "loop" "walk" {
  iterator "keyset" {
    cursor { k = %s }
    init { sql = "SELECT k FROM t ORDER BY k LIMIT 1" }
    next {
      sql  = "SELECT k FROM t WHERE k > ? ORDER BY k LIMIT 1"
      args = [cursor.k]
    }
  }
  do {
    exec "write" {
      sql  = "INSERT INTO out (v) VALUES (?)"
      args = [%s]
    }
  }
}
`, test.declared, test.element))

			_, err := atlasscript.RunLoop(context.Background(), db, scripts[0], sqliteOptions())

			c.Assert(err, qt.IsNil)
			var stored string
			c.Assert(db.QueryRow("SELECT CAST(v AS TEXT) FROM out").Scan(&stored), qt.IsNil)
			c.Assert(stored, qt.Equals, test.stored)
		})
	}
}

// A constant that no driver value holds is refused before the script connects.
func TestParse_RefusesAConstantThatCannotBeBoundExactly(t *testing.T) {
	tests := []struct {
		name     string
		constant string
	}{
		{name: "a whole number above 64 bits", constant: "18446744073709551617"},
		{name: "a decimal beyond a float64", constant: "12345678901234567.0001"},
		{name: "a number beyond a float64", constant: "1e400"},
		{name: "a negated decimal beyond a float64", constant: "-12345678901234567.0001"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			scripts, err := atlasscript.Parse([]byte(fmt.Sprintf(`
script "exec" "e" {
  exec "e" {
    sql  = "DELETE FROM t WHERE k = ?"
    args = [%s]
  }
}
`, test.constant)), "script.hcl")

			c.Assert(err, qt.ErrorMatches, `script.hcl:5: args element .*cannot be bound exactly.*`)
			c.Assert(scripts, qt.IsNil)
		})
	}
}

// A constant above the signed range binds as an unsigned integer, one a
// float64 holds binds as a float, and a computed fraction is rounded.
func TestParse_AcceptsAConstantADriverValueHolds(t *testing.T) {
	tests := []struct {
		name     string
		constant string
	}{
		{name: "the largest unsigned integer", constant: "18446744073709551615"},
		{name: "a tenth", constant: "0.1"},
		{name: "a large float", constant: "1e300"},
		{name: "a computed fraction", constant: "1 / 3"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			scripts, err := atlasscript.Parse([]byte(fmt.Sprintf(`
script "exec" "e" {
  exec "e" {
    sql  = "DELETE FROM t WHERE k = ?"
    args = [%s]
  }
}
`, test.constant)), "script.hcl")

			c.Assert(err, qt.IsNil)
			c.Assert(scripts, qt.HasLen, 1)
		})
	}
}
