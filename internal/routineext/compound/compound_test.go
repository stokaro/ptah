package compound_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lexer"
	"ptah.run/internal/routineext/compound"
)

// TestOpensBlock tells an IF or a REPEAT that opens a block from one that
// stands inside a statement: a function call, or the IF of an IF EXISTS or IF
// NOT EXISTS guard, which a name follows. An EXISTS subquery after IF is the
// IF statement's condition, and every other keyword opens what it opens.
func TestOpensBlock(t *testing.T) {
	tests := []struct {
		name    string
		keyword string
		rest    string
		want    bool
	}{
		{name: "an IF statement", keyword: "IF", rest: " a > 1 THEN SET b = 1; END IF;", want: true},
		{name: "a parenthesized IF condition", keyword: "IF", rest: " (a > 1) THEN SET b = 1; END IF;", want: true},
		{name: "the IF function", keyword: "IF", rest: "(a > 1, 'x', 'y');", want: false},
		{name: "an IF EXISTS guard", keyword: "IF", rest: " EXISTS tmp;", want: false},
		{name: "an IF NOT EXISTS guard", keyword: "IF", rest: " NOT EXISTS `tmp` (id INT);", want: false},
		{name: "an IF EXISTS subquery", keyword: "IF", rest: " EXISTS (SELECT 1) THEN SET b = 1; END IF;", want: true},
		{name: "an IF NOT EXISTS subquery", keyword: "IF", rest: " NOT EXISTS(SELECT 1) THEN SET b = 1; END IF;", want: true},
		{name: "an IF NOT condition", keyword: "IF", rest: " NOT done THEN SET b = 1; END IF;", want: true},
		{name: "a REPEAT statement", keyword: "REPEAT", rest: "\n  SET i = i + 1;\nUNTIL i > 3 END REPEAT;", want: true},
		{name: "the REPEAT function", keyword: "REPEAT", rest: " ('x', 3);", want: false},
		{name: "a comment before the REPEAT arguments", keyword: "REPEAT", rest: " /* n */ ('x', 3);", want: false},
		{name: "a WHILE", keyword: "WHILE", rest: " (i < 3) DO SET i = i + 1; END WHILE;", want: true},
		{name: "a CASE", keyword: "CASE", rest: " WHEN a THEN 1 END", want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(compound.OpensBlock(test.keyword, test.rest, lexer.Options{}), qt.Equals, test.want)
		})
	}
}
