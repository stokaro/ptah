package precedence_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lexer"
	"ptah.run/internal/precedence"
)

// nestedIn writes levels of IN around innermost, each over a list of one.
func nestedIn(levels int, innermost string) string {
	return strings.Repeat("b IN (", levels) + innermost + strings.Repeat(")", levels)
}

// nestedListIn writes levels of IN around innermost, each over a list of two.
func nestedListIn(levels int, innermost string) string {
	return strings.Repeat("b IN (c, ", levels) + innermost + strings.Repeat(")", levels)
}

// nestedReadings is each operator table with the options its dialect reads an
// expression with.
func nestedReadings() []struct {
	scheme string
	lexing lexer.Options
} {
	return []struct {
		scheme string
		lexing lexer.Options
	}{
		{scheme: precedence.MySQLOperators, lexing: mysqlLexing},
		{scheme: precedence.ClickHouseOperators, lexing: clickHouseLexing},
		{scheme: precedence.PostgreSQLOperators, lexing: postgresLexing},
	}
}

// TestCanonical_ReadsANestedINOnce compares the work of reading conditions of
// 8 and 16 nested levels. Twice the levels are twice the text, so the work
// grows a few times, where reading an operand again at each level makes it 256
// times as much.
func TestCanonical_ReadsANestedINOnce(t *testing.T) {
	forms := []struct {
		name  string
		write func(levels int, innermost string) string
		inner string
		read  bool
	}{
		{name: "one element", write: nestedIn, inner: "n = 1", read: true},
		{name: "two elements", write: nestedListIn, inner: "n = 1", read: true},
		{name: "one element around a condition that is not read", write: nestedIn, inner: "n +"},
		{name: "two elements around a condition that is not read", write: nestedListIn, inner: "n +"},
	}
	for _, reading := range nestedReadings() {
		for _, form := range forms {
			t.Run(reading.scheme+"/"+form.name, func(t *testing.T) {
				c := qt.New(t)
				shallow, deep := form.write(8, form.inner), form.write(16, form.inner)
				_, read := precedence.Canonical(deep, reading.scheme, reading.lexing)
				c.Assert(read, qt.Equals, form.read)

				atEight := testing.AllocsPerRun(1, func() { precedence.Canonical(shallow, reading.scheme, reading.lexing) })
				atSixteen := testing.AllocsPerRun(1, func() { precedence.Canonical(deep, reading.scheme, reading.lexing) })

				c.Assert(atSixteen <= 4*atEight, qt.IsTrue, qt.Commentf("8 levels allocate %v times, 16 levels %v", atEight, atSixteen))
			})
		}
	}
}

// TestCanonical_ReadsAnINNestedDeeply reads 200 levels, and tells two
// conditions apart that differ in the innermost literal alone.
func TestCanonical_ReadsAnINNestedDeeply(t *testing.T) {
	for _, reading := range nestedReadings() {
		t.Run(reading.scheme, func(t *testing.T) {
			c := qt.New(t)

			one, read := precedence.Canonical(nestedIn(200, "n = 1"), reading.scheme, reading.lexing)
			c.Assert(read, qt.IsTrue)
			again, read := precedence.Canonical(nestedIn(200, "(n) = (1)"), reading.scheme, reading.lexing)
			c.Assert(read, qt.IsTrue)
			two, read := precedence.Canonical(nestedIn(200, "n = 2"), reading.scheme, reading.lexing)
			c.Assert(read, qt.IsTrue)

			c.Assert(again, qt.Equals, one)
			c.Assert(two, qt.Not(qt.Equals), one)
		})
	}
}
