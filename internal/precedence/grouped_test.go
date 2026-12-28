package precedence_test

import (
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/precedence"
)

// A group around a tuple written as a list is found wherever it stands, at
// its opening parenthesis: after an operator word, inside an argument list or
// an array, inside a call of tuple, and inside another such group. ClickHouse
// 24.10 reads each as a tuple holding the list, and 26.3 and 26.11 as the
// list.
func TestGroupedTuple_HappyPath(t *testing.T) {
	rows := []struct {
		name       string
		expression string
		wantOffset int
		wantTuple  string
	}{
		{name: "a group around a tuple", expression: "((1, 2))", wantOffset: 0, wantTuple: "(1, 2)"},
		{name: "spaces inside the group", expression: "( (a, b) )", wantOffset: 0, wantTuple: " (a, b) "},
		{name: "two groups", expression: "(((1, 2)))", wantOffset: 1, wantTuple: "(1, 2)"},
		{name: "after IN", expression: "a IN ((1, 2))", wantOffset: 5, wantTuple: "(1, 2)"},
		{name: "after NOT in lower case", expression: "not ((1, 2))", wantOffset: 4, wantTuple: "(1, 2)"},
		{name: "inside a call of tuple", expression: "tuple(((1, 2)))", wantOffset: 6, wantTuple: "(1, 2)"},
		{name: "as an argument", expression: "if(a, ((1, 2)), b)", wantOffset: 6, wantTuple: "(1, 2)"},
		{name: "in an array", expression: "[((1, 2))]", wantOffset: 1, wantTuple: "(1, 2)"},
		{name: "around a tuple holding a tuple", expression: "(((1, 2), 3))", wantOffset: 0, wantTuple: "((1, 2), 3)"},
		{name: "around a tuple holding an array", expression: "(([1, 2], 3))", wantOffset: 0, wantTuple: "([1, 2], 3)"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			offset, tuple, found := precedence.GroupedTuple(row.expression, precedence.ClickHouseOperators, clickHouseLexing)

			c.Assert(found, qt.IsTrue)
			c.Assert(offset, qt.Equals, row.wantOffset)
			c.Assert(tuple, qt.Equals, row.wantTuple)
		})
	}
}

// A parenthesis right after a function name opens its call, so a call whose
// one argument is a tuple holds no group; nor does a group around one value,
// around the empty tuple, or around an array, nor a tuple written as a list
// that is not alone in its parentheses. An unknown scheme reads every word as
// a function name.
func TestGroupedTuple_FailurePath(t *testing.T) {
	rows := []struct {
		name       string
		expression string
		scheme     string
	}{
		{name: "a tuple", expression: "(1, 2)", scheme: precedence.ClickHouseOperators},
		{name: "a call of tuple", expression: "tuple((1, 2))", scheme: precedence.ClickHouseOperators},
		{name: "a call of another function", expression: "length((1, 2))", scheme: precedence.ClickHouseOperators},
		{name: "a tuple holding a tuple", expression: "((1, 2), 3)", scheme: precedence.ClickHouseOperators},
		{name: "a group around one value", expression: "((1))", scheme: precedence.ClickHouseOperators},
		{name: "a group around the empty tuple", expression: "(())", scheme: precedence.ClickHouseOperators},
		{name: "a group around an array", expression: "([1, 2])", scheme: precedence.ClickHouseOperators},
		{name: "a group around a grouped array", expression: "(([1, 2]))", scheme: precedence.ClickHouseOperators},
		{name: "an element after the tuple", expression: "((1, 2).1)", scheme: precedence.ClickHouseOperators},
		{name: "an operator after the tuple", expression: "((1, 2) = a)", scheme: precedence.ClickHouseOperators},
		{name: "a tuple in an array", expression: "[(1, 2)]", scheme: precedence.ClickHouseOperators},
		{name: "a word of an unknown scheme", expression: "a IN ((1, 2))", scheme: "unknown"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			offset, tuple, found := precedence.GroupedTuple(row.expression, row.scheme, clickHouseLexing)

			c.Assert(found, qt.IsFalse)
			c.Assert(offset, qt.Equals, 0)
			c.Assert(tuple, qt.Equals, "")
		})
	}
}

// ClickHouse 26.11 reports DEFAULT ((a, b)) as written and reads it as
// (a, b), so the reader gives back each group around a tuple written as a
// list without its parentheses, nested groups included, and keeps everything
// else as the server wrote it.
func TestWithoutTupleGroups(t *testing.T) {
	rows := []struct {
		name       string
		expression string
		want       string
	}{
		{name: "an inner group on the right", expression: "((a, ((b, c))))", want: "(a, (b, c))"},
		{name: "an inner group on the left", expression: "((((a, b)), c))", want: "((a, b), c)"},
		{name: "a group around a tuple of names", expression: "((a, b))", want: "(a, b)"},
		{name: "a group around an operation", expression: "((1 + 1, 2))", want: "(1 + 1, 2)"},
		{name: "two groups", expression: "(((a, b)))", want: "(a, b)"},
		{name: "two groups side by side", expression: "((a, b)) = ((c, d))", want: "(a, b) = (c, d)"},
		{name: "inside a call of tuple", expression: "tuple(((a, b)))", want: "tuple((a, b))"},
		{name: "after IN", expression: "a IN ((b, c))", want: "a IN (b, c)"},
		{name: "a call of tuple", expression: "tuple((a, b))", want: "tuple((a, b))"},
		{name: "a tuple", expression: "(a, b)", want: "(a, b)"},
		{name: "a group around one value", expression: "((a))", want: "((a))"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got := precedence.WithoutTupleGroups(row.expression, precedence.ClickHouseOperators, clickHouseLexing)

			c.Assert(got, qt.Equals, row.want)
		})
	}
}

// An expression that holds no such group, and any expression where the
// dialect states no reason, is not refused.
func TestRefuseGroupedTuple_HappyPath(t *testing.T) {
	rows := []struct {
		name       string
		expression string
		reason     string
	}{
		{name: "a tuple", expression: "(1, 2)", reason: "the lines disagree"},
		{name: "a call that holds the tuple", expression: "tuple((1, 2))", reason: "the lines disagree"},
		{name: "the empty expression", expression: "", reason: "the lines disagree"},
		{name: "a group without a reason", expression: "((1, 2))"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			offset, err := precedence.RefuseGroupedTuple(row.expression, precedence.ClickHouseOperators, clickHouseLexing, row.reason)

			c.Assert(err, qt.IsNil)
			c.Assert(offset, qt.Equals, 0)
		})
	}
}

// The refusal names the expression, the tuple trimmed of the spaces around it
// and the tuple that holds it, then the reason, and answers where the group
// opens.
func TestRefuseGroupedTuple_FailurePath(t *testing.T) {
	rows := []struct {
		name       string
		expression string
		wantOffset int
		wantErr    string
	}{
		{
			name: "a group around a tuple", expression: "((1, 2))", wantOffset: 0,
			wantErr: "((1, 2)) writes the tuple (1, 2) in a group of its own: write (1, 2) for the tuple, or tuple((1, 2)) for a tuple that holds it; the lines disagree",
		},
		{
			name: "spaces inside the group, after IN", expression: "a IN ( (1, 2) )", wantOffset: 5,
			wantErr: "a IN ( (1, 2) ) writes the tuple (1, 2) in a group of its own: write (1, 2) for the tuple, or tuple((1, 2)) for a tuple that holds it; the lines disagree",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			offset, err := precedence.RefuseGroupedTuple(row.expression, precedence.ClickHouseOperators, clickHouseLexing, "the lines disagree")

			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(row.wantErr))
			c.Assert(offset, qt.Equals, row.wantOffset)
		})
	}
}
