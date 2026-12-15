package precedence_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/precedence"
)

// postgresLexing reads text the way the PostgreSQL dialect's lexer does.
var postgresLexing = dialectlexer.Options(platform.Postgres)

// TestCanonical_PostgreSQL_HappyPath pins the key for a declared condition and
// for the text pg_get_constraintdef prints for a CHECK declared with it. The
// first stored spelling is what PostgreSQL 18 prints, which YugabyteDB 2024.2
// and 2026.1 print too; a second is what CockroachDB 26.4 prints where it
// prints another.
func TestCanonical_PostgreSQL_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		stored   []string
		want     string
	}{
		{
			name:     "AND",
			declared: "n > 0 AND n < 100",
			stored:   []string{"((n > 0) AND (n < 100))"},
			want:     "`n` > 0 AND `n` < 100",
		},
		{
			name:     "AND inside OR",
			declared: "n > 0 OR n IS NULL AND n <> 5",
			stored:   []string{"((n > 0) OR ((n IS NULL) AND (n <> 5)))", "((n > 0) OR ((n IS NULL) AND (n != 5)))"},
			want:     "`n` > 0 OR `n` IS NULL AND `n` <> 5",
		},
		{
			name:     "a group around OR",
			declared: "(n > 0 OR a > 0) AND b > 0",
			stored:   []string{"(((n > 0) OR (a > 0)) AND (b > 0))"},
			want:     "(`n` > 0 OR `a` > 0) AND `b` > 0",
		},
		{
			name:     "three conditions under AND",
			declared: "n > 0 AND a > 0 AND b > 0",
			stored:   []string{"((n > 0) AND (a > 0) AND (b > 0))", "(((n > 0) AND (a > 0)) AND (b > 0))"},
			want:     "`n` > 0 AND `a` > 0 AND `b` > 0",
		},
		{
			name:     "NOT before a comparison",
			declared: "NOT n = 5 AND a > 0",
			stored:   []string{"((NOT (n = 5)) AND (a > 0))"},
			want:     "NOT `n` = 5 AND `a` > 0",
		},
		{
			name:     "NOT over IS NULL",
			declared: "NOT (n IS NULL) OR n != 7",
			stored:   []string{"((NOT (n IS NULL)) OR (n <> 7))", "((NOT (n IS NULL)) OR (n != 7))"},
			want:     "NOT `n` IS NULL OR `n` <> 7",
		},
		{
			name:     "NOT under AND",
			declared: "f OR NOT f AND f IS NULL",
			stored:   []string{"(f OR ((NOT f) AND (f IS NULL)))"},
			want:     "`f` OR NOT `f` AND `f` IS NULL",
		},
		{
			name:     "IS after a comparison",
			declared: "n = 1 IS NOT TRUE",
			stored:   []string{"((n = 1) IS NOT TRUE)", "((n = 1) IS NOT true)"},
			want:     "`n` = 1 IS NOT TRUE",
		},
		{
			name:     "IS NULL",
			declared: "n IS NULL OR n > 1",
			stored:   []string{"((n IS NULL) OR (n > 1))"},
			want:     "`n` IS NULL OR `n` > 1",
		},
		{
			name:     "IS DISTINCT FROM",
			declared: "n IN (1) OR n IS DISTINCT FROM a",
			stored:   []string{"((n = 1) OR (n IS DISTINCT FROM a))"},
			want:     "`n` = 1 OR `n` IS DISTINCT FROM `a`",
		},
		{
			name:     "BETWEEN",
			declared: "n BETWEEN 1 AND 10 OR n IS NULL",
			stored:   []string{"(((n >= 1) AND (n <= 10)) OR (n IS NULL))", "((n BETWEEN 1 AND 10) OR (n IS NULL))"},
			want:     "`n` >= 1 AND `n` <= 10 OR `n` IS NULL",
		},
		{
			name:     "BETWEEN before a comparison",
			declared: "n BETWEEN 1 AND 10 = f",
			stored:   []string{"(((n >= 1) AND (n <= 10)) = f)", "((n BETWEEN 1 AND 10) = f)"},
			want:     "(`n` >= 1 AND `n` <= 10) = `f`",
		},
		{
			name:     "IN over a list",
			declared: "n IN (1, 2, 3) OR a > 0",
			stored:   []string{"((n = ANY (ARRAY[1, 2, 3])) OR (a > 0))", "((n IN (1, 2, 3)) OR (a > 0))"},
			want:     "`n` IN (1, 2, 3) OR `a` > 0",
		},
		{
			name:     "IN before IS",
			declared: "n IN (1, 2) IS NOT NULL",
			stored:   []string{"((n = ANY (ARRAY[1, 2])) IS NOT NULL)", "((n IN (1, 2)) IS NOT NULL)"},
			want:     "`n` IN (1, 2) IS NOT NULL",
		},
		{
			name:     "a string list",
			declared: "s IN ('a', 'b')",
			stored:   []string{"(s = ANY (ARRAY['a'::text, 'b'::text]))"},
			want:     "`s` IN ('a', 'b')",
		},
		{
			name:     "NOT IN, NOT LIKE and NOT BETWEEN",
			declared: "n NOT IN (1, 2) AND s NOT LIKE 'x%' AND n NOT BETWEEN 3 AND 4",
			stored: []string{
				"((n <> ALL (ARRAY[1, 2])) AND (s !~~ 'x%'::text) AND ((n < 3) OR (n > 4)))",
				"(((n NOT IN (1, 2)) AND (s NOT LIKE 'x%'::text)) AND (n NOT BETWEEN 3 AND 4))",
			},
			want: "`n` NOT IN (1, 2) AND `s` NOT LIKE 'x%' AND (`n` < 3 OR `n` > 4)",
		},
		{
			name:     "LIKE",
			declared: "s LIKE 'a%' OR s IS NULL",
			stored:   []string{"((s ~~ 'a%'::text) OR (s IS NULL))", "((s LIKE 'a%'::text) OR (s IS NULL))"},
			want:     "`s` LIKE 'a%' OR `s` IS NULL",
		},
		{
			name:     "|| before LIKE",
			declared: "s || 'x' LIKE 'a%'",
			stored:   []string{"((s || 'x'::text) ~~ 'a%'::text)", "((s || 'x'::text) LIKE 'a%'::text)"},
			want:     "`s` || 'x' LIKE 'a%'",
		},
		{
			name:     "a cast",
			declared: "n::text <> '' AND a > 0",
			stored:   []string{"(((n)::text <> ''::text) AND (a > 0))", "((n::text != ''::text) AND (a > 0))"},
			want:     "CAST(`n`, 'text') <> '' AND `a` > 0",
		},
		{
			name:     "CAST and a type in upper case",
			declared: "CAST(n AS TEXT) <> ''",
			stored:   []string{"((n)::text <> ''::text)"},
			want:     "CAST(`n`, 'text') <> ''",
		},
		{
			name:     "arithmetic",
			declared: "- n < a - b - 1 AND n % 2 = 0",
			stored:   []string{"(((- n) < ((a - b) - 1)) AND ((n % 2) = 0))", "(((-n) < ((a - b) - 1)) AND ((n % 2) = 0))"},
			want:     "-`n` < `a` - `b` - 1 AND `n` % 2 = 0",
		},
		{
			name:     "multiplication before addition",
			declared: "n + a * b > 0",
			stored:   []string{"((n + (a * b)) > 0)"},
			want:     "`n` + `a` * `b` > 0",
		},
		{
			name:     "function calls",
			declared: "LOWER(s) <> UPPER(s) OR length(s) > 3",
			stored:   []string{"((lower(s) <> upper(s)) OR (length(s) > 3))", "((lower(s) != upper(s)) OR (length(s) > 3))"},
			want:     "lower(`s`) <> upper(`s`) OR length(`s`) > 3",
		},
		{
			name:     "a name in upper case folds",
			declared: "N > 0",
			stored:   []string{"(n > 0)"},
			want:     "`n` > 0",
		},
		{
			name:     "a default PostgreSQL stores in its groups",
			declared: "1 + 2 * 3",
			stored:   []string{"(1 + (2 * 3))"},
			want:     "1 + 2 * 3",
		},
		{
			name:     "an unquoted non-ASCII letter keeps its case",
			declared: "Ä > 0",
			stored:   []string{`("Ä" > 0)`},
			want:     "`Ä` > 0",
		},
		{
			name:     "an unquoted name folds A to Z only",
			declared: "ÄB > 0",
			stored:   []string{`("Äb" > 0)`},
			want:     "`Äb` > 0",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declared, declaredRead := precedence.Canonical(test.declared, precedence.PostgreSQLOperators, postgresLexing)
			c.Assert(declaredRead, qt.IsTrue)
			c.Assert(declared, qt.Equals, test.want)
			for _, spelling := range test.stored {
				stored, storedRead := precedence.Canonical(spelling, precedence.PostgreSQLOperators, postgresLexing)
				c.Assert(storedRead, qt.IsTrue, qt.Commentf("%s", spelling))
				c.Assert(stored, qt.Equals, test.want, qt.Commentf("%s", spelling))
			}
		})
	}
}

// TestCanonical_PostgreSQL_DistinctConditions pins that two conditions the
// grouping or an operand tells apart keep two keys.
func TestCanonical_PostgreSQL_DistinctConditions(t *testing.T) {
	tests := []struct {
		name        string
		left, right string
	}{
		{name: "OR inside AND, and AND inside OR", left: "(n > 0 OR a > 0) AND b > 0", right: "n > 0 OR a > 0 AND b > 0"},
		{name: "NOT over AND, and NOT under AND", left: "NOT (n = 5 AND a > 0)", right: "NOT n = 5 AND a > 0"},
		{name: "a different bound", left: "n > 0 AND n < 100", right: "((n > 0) AND (n < 101))"},
		{name: "LIKE over ||, and || over LIKE", left: "s LIKE 'a' || 'b'", right: "((s ~~ 'a'::text) || 'b'::text)"},
		{name: "a quoted name keeps its case", left: `"N" > 0`, right: "(n > 0)"},
		{name: "another list", left: "n IN (1, 2)", right: "(n = ANY (ARRAY[1, 3]))"},
		{name: "IN and NOT IN", left: "n IN (1, 2)", right: "(n <> ALL (ARRAY[1, 2]))"},
		{name: "a cast to another type", left: "n::text <> ''", right: "((n)::varchar <> ''::text)"},
		{name: "a string cast to another type", left: "s <> 'a'", right: "(s <> 'a'::character varying)"},
		{name: "addition inside multiplication", left: "(1 + 2) * 3", right: "(1 + (2 * 3))"},
		{name: "a lower-case non-ASCII name and an upper-case one", left: `"ä" > 0`, right: "Ä > 0"},
		{name: "a comparison cast to text, and the comparison", left: "((('a'::text = x))::text = 't'::text)", right: "('a' = x) = 't'"},
		{name: "a sum cast to text, and the sum", left: "('1' + x)::text = 'b'", right: "'1' + x = 'b'"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			left, leftRead := precedence.Canonical(test.left, precedence.PostgreSQLOperators, postgresLexing)
			right, rightRead := precedence.Canonical(test.right, precedence.PostgreSQLOperators, postgresLexing)
			c.Assert(leftRead, qt.IsTrue)
			c.Assert(rightRead, qt.IsTrue)
			c.Assert(left, qt.Not(qt.Equals), right)
		})
	}
}

// TestCanonical_PostgreSQL_FailurePath pins conditions the PostgreSQL table
// does not read, so a caller compares them as written.
func TestCanonical_PostgreSQL_FailurePath(t *testing.T) {
	tests := []struct {
		name       string
		expression string
	}{
		{name: "ILIKE", expression: "s ILIKE 'a%'"},
		{name: "an operator the table does not hold", expression: "s ~ 'a'"},
		{name: "ANY over an array of one", expression: "n = ANY (ARRAY[1])"},
		{name: "IN over a list CockroachDB writes with a trailing comma", expression: "n IN (1,)"},
		{name: "BETWEEN SYMMETRIC", expression: "n BETWEEN SYMMETRIC 1 AND 10"},
		{name: "CASE", expression: "CASE WHEN n > 0 THEN true END"},
		{name: "CURRENT_TIMESTAMP", expression: "CURRENT_TIMESTAMP"},
		{name: "an array type", expression: "(n)::integer[]"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, read := precedence.Canonical(test.expression, precedence.PostgreSQLOperators, postgresLexing)
			c.Assert(read, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}

// TestRefutes pins which schemes make two differing keys two different
// defaults.
func TestRefutes(t *testing.T) {
	tests := []struct {
		scheme string
		want   bool
	}{
		{scheme: precedence.MySQLOperators, want: true},
		{scheme: precedence.ClickHouseOperators, want: true},
		{scheme: precedence.PostgreSQLOperators, want: false},
		{scheme: "unknown", want: false},
	}
	for _, test := range tests {
		t.Run(test.scheme, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(precedence.Refutes(test.scheme), qt.Equals, test.want)
		})
	}
}

// TestRead_HappyPath pins whether a key holds a cast: PostgreSQL 18 casts each
// element of an IN list on a numeric, char(n) or enum column, and the cast
// cannot be taken away to compare the rest, so a caller has to know it is
// there.
func TestRead_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		expression string
		want       string
		casts      bool
	}{
		{name: "a declared list", expression: "n IN (1, 2)", want: "`n` IN (1, 2)"},
		{
			name:       "numeric",
			expression: "(n = ANY (ARRAY[(1)::numeric, (2)::numeric]))",
			want:       "`n` IN (CAST(1, 'numeric'), CAST(2, 'numeric'))",
			casts:      true,
		},
		{
			name:       "char(n)",
			expression: "(c = ANY (ARRAY['a'::bpchar, 'b'::bpchar]))",
			want:       "`c` IN (CAST('a', 'bpchar'), CAST('b', 'bpchar'))",
			casts:      true,
		},
		{
			name:       "CAST written as a call",
			expression: "CAST(n AS numeric) > 0",
			want:       "CAST(`n`, 'numeric') > 0",
			casts:      true,
		},
		{name: "a string cast to text is the string", expression: "(s ~~ 'a%'::text)", want: "`s` LIKE 'a%'"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			key, casts, ok := precedence.Read(test.expression, precedence.PostgreSQLOperators, postgresLexing)
			c.Assert(ok, qt.IsTrue)
			c.Assert(key, qt.Equals, test.want)
			c.Assert(casts, qt.Equals, test.casts)
		})
	}
}

// TestRead_FailurePath pins that an expression the scheme cannot read reports
// no key and no cast.
func TestRead_FailurePath(t *testing.T) {
	c := qt.New(t)
	key, casts, ok := precedence.Read("((v)::text = ANY ((ARRAY['a'::character varying])::text[]))", precedence.PostgreSQLOperators, postgresLexing)
	c.Assert(ok, qt.IsFalse)
	c.Assert(casts, qt.IsFalse)
	c.Assert(key, qt.Equals, "")
}

// TestReadWithoutCasts_PostgreSQL_HappyPath pins the key without casts of an
// IN list as an author writes it and as PostgreSQL 18 and CockroachDB 26.4
// store it, with the casts each adds to the elements or the column: one key
// for one list, so a key that differs says the list changed
// (stokaro/ptah#7435).
func TestReadWithoutCasts_PostgreSQL_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		stored   []string
		want     string
	}{
		{
			name:     "numeric",
			declared: "n IN (1, 2)",
			stored:   []string{"(n = ANY (ARRAY[(1)::numeric, (2)::numeric]))", "(n IN (1, 2))"},
			want:     "`n` IN (1, 2)",
		},
		{
			name:     "varchar",
			declared: "k IN ('a', 'b')",
			stored:   []string{"((k)::text = ANY ((ARRAY['a'::character varying, 'b'::character varying])::text[]))", "(k IN ('a'::text, 'b'::text))"},
			want:     "`k` IN ('a', 'b')",
		},
		{
			name:     "char(n)",
			declared: "c IN ('a', 'b')",
			stored:   []string{"(c = ANY (ARRAY['a'::bpchar, 'b'::bpchar]))", "(c IN ('a'::text, 'b'::text))"},
			want:     "`c` IN ('a', 'b')",
		},
		{
			name:     "enum",
			declared: "m IN ('a', 'b')",
			stored:   []string{"(m = ANY (ARRAY['a'::mood, 'b'::mood]))", "(m IN ('a'::public.mood, 'b'::public.mood))"},
			want:     "`m` IN ('a', 'b')",
		},
		{
			name:     "CAST written as a call",
			declared: "n IN (CAST(1 AS numeric), 2)",
			stored:   []string{"(n = ANY (ARRAY[(1)::numeric, (2)::numeric]))"},
			want:     "`n` IN (1, 2)",
		},
	}
	for _, test := range tests {
		for _, expression := range append([]string{test.declared}, test.stored...) {
			t.Run(test.name+": "+expression, func(t *testing.T) {
				c := qt.New(t)

				got, ok := precedence.ReadWithoutCasts(expression, precedence.PostgreSQLOperators, postgresLexing)

				c.Assert(ok, qt.IsTrue)
				c.Assert(got, qt.Equals, test.want)
			})
		}
	}
}

// TestReadWithoutCasts_PostgreSQL_KeepsTheRest pins that taking the casts away
// leaves what differs: a list with another element keeps it, and Read still
// writes the casts.
func TestReadWithoutCasts_PostgreSQL_KeepsTheRest(t *testing.T) {
	c := qt.New(t)

	bare, bareRead := precedence.ReadWithoutCasts("(n = ANY (ARRAY[(1)::numeric, (3)::numeric]))", precedence.PostgreSQLOperators, postgresLexing)
	key, casts, read := precedence.Read("(n = ANY (ARRAY[(1)::numeric, (3)::numeric]))", precedence.PostgreSQLOperators, postgresLexing)

	c.Assert(bareRead, qt.IsTrue)
	c.Assert(bare, qt.Equals, "`n` IN (1, 3)")
	c.Assert(read, qt.IsTrue)
	c.Assert(casts, qt.IsTrue)
	c.Assert(key, qt.Equals, "`n` IN (CAST(1, 'numeric'), CAST(3, 'numeric'))")
}
