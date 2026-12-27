package storedexpr_test

import (
	_ "embed" // Reads the measured expressions.
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/storedexpr"
)

// measured holds a verdict, an index expression and the text Oracle 23.26.4
// stores for it, one to a line, read from USER_IND_EXPRESSIONS after a CREATE
// INDEX. The account in front of its own function is left out, as the reader
// leaves it out.
//
//go:embed testdata/oracle.tsv
var measured string

// TestCompare_ReadsWhatOracleStores compares each measured expression with the
// text the server stores for it. The two are one expression, so no pair is
// different, and a pair the texts do not settle is undecided.
func TestCompare_ReadsWhatOracleStores(t *testing.T) {
	verdicts := map[string]storedexpr.Verdict{"same": storedexpr.Same, "undecided": storedexpr.Undecided}
	lines := strings.Split(strings.TrimSpace(measured), "\n")
	qt.New(t).Assert(len(lines) > 150, qt.IsTrue)
	for _, line := range lines {
		fields := strings.Split(line, "\t")
		t.Run(fields[1], func(t *testing.T) {
			c := qt.New(t)
			c.Assert(fields, qt.HasLen, 3)
			c.Assert(storedexpr.Compare(fields[1], fields[2], "oracle"), qt.Equals, verdicts[fields[0]])
			c.Assert(storedexpr.Compare(fields[2], fields[2], "oracle"), qt.Equals, storedexpr.Same)
		})
	}
}

// TestCompare_Different pairs two expressions that no rewrite makes one.
func TestCompare_Different(t *testing.T) {
	tests := []struct{ name, declared, stored string }{
		{name: "another function", declared: "LOWER(b)", stored: `UPPER("B")`},
		{name: "another column", declared: "UPPER(c)", stored: `UPPER("B")`},
		{name: "a column in another case", declared: `UPPER("b")`, stored: `UPPER("B")`},
		{name: "another operator", declared: "a - c", stored: `"A"+"C"`},
		{name: "another number", declared: "a * 3", stored: `"A"*2`},
		{name: "another string", declared: "b || 'eur'", stored: `"B"||'usd'`},
		{name: "a column left out", declared: "price * qty", stored: `"PRICE"*"QTY"*"RATE"`},
		{name: "another format", declared: "TRUNC(d, 'MM')", stored: `TRUNC("D",'fmyyyy')`},
		{name: "another direction", declared: "CASE WHEN a > 0 THEN 1 END", stored: `CASE  WHEN "A"<0 THEN 1 END`},
		{name: "another value of a flag", declared: "CASE WHEN s = 'open' THEN id END", stored: `CASE "S" WHEN 'closed' THEN "ID" END`},
		{name: "columns in another order", declared: "a || b", stored: `"B"||"A"`},
		{name: "another part of a date", declared: "EXTRACT(YEAR FROM d)", stored: `EXTRACT(MONTH FROM "D")`},
		{name: "two declarations", declared: "CASE WHEN a IN (1, 3) THEN 1 END", stored: "CASE WHEN a IN (1, 2) THEN 1 END"},
		{name: "a function left out", declared: "NVL(UPPER(b), 'x')", stored: `NVL("B",'x')`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(storedexpr.Compare(test.declared, test.stored, "oracle"), qt.Equals, storedexpr.Different)
		})
	}
}

// TestCompare_UndecidedPairs pairs two expressions whose texts do not prove
// that they are two.
func TestCompare_UndecidedPairs(t *testing.T) {
	tests := []struct{ name, declared, stored string }{
		{name: "another grouping", declared: "a + c * 2", stored: `("A"+"C")*2`},
		{name: "a factor left out", declared: "price * qty * 2", stored: `"PRICE"*"QTY"`},
		{name: "a text in another letter case", declared: "b || 'eur'", stored: `"B"||'EUR'`},
		{name: "a list", declared: "CASE WHEN a IN (1, 3) THEN 1 END", stored: `CASE  WHEN ("A"=1 OR "A"=2) THEN 1 END`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(storedexpr.Compare(test.declared, test.stored, "oracle"), qt.Equals, storedexpr.Undecided)
		})
	}
}
