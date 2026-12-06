package barename_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/barename"
)

// TestRules_Bare decides which names Oracle's descriptor writes without
// quotes, and which the zero value does: ASCII letters, digits and
// underscores, with Oracle's $ and # after the first character, a letter
// first on Oracle, and no keyword.
func TestRules_Bare(t *testing.T) {
	described, found := platform.Lookup("oracle")
	oracle := barename.FromDescriptor(described)
	tests := []struct {
		name  string
		rules barename.Rules
		value string
		want  bool
	}{
		{name: "oracle lower case", rules: oracle, value: "orders", want: true},
		{name: "oracle digits after the first character", rules: oracle, value: "t2", want: true},
		{name: "oracle a dollar sign inside", rules: oracle, value: "a$b", want: true},
		{name: "oracle a number sign inside", rules: oracle, value: "a#b", want: true},
		{name: "oracle a dollar sign first", rules: oracle, value: "$ab", want: false},
		{name: "oracle a digit first", rules: oracle, value: "2t", want: false},
		{name: "oracle an underscore first", rules: oracle, value: "_a", want: false},
		{name: "oracle a keyword in any case", rules: oracle, value: "Comment", want: false},
		{name: "oracle a space", rules: oracle, value: "a b", want: false},
		{name: "oracle a non-ASCII letter", rules: oracle, value: "été", want: false},
		{name: "oracle the empty name", rules: oracle, value: "", want: false},
		{name: "zero value an underscore first", rules: barename.Rules{}, value: "_a", want: true},
		{name: "zero value a dollar sign inside", rules: barename.Rules{}, value: "a$b", want: false},
		{name: "zero value a word another dialect reserves", rules: barename.Rules{}, value: "comment", want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(found, qt.IsTrue)
			c.Assert(test.rules.Bare(test.value), qt.Equals, test.want)
		})
	}
}

// TestSortedKeywords puts keywords in the form Rules.Keywords holds: upper
// case, sorted, each once. No keywords is nil.
func TestSortedKeywords(t *testing.T) {
	c := qt.New(t)

	c.Assert(barename.SortedKeywords([]string{"size", "Comment", "SIZE", "access"}), qt.DeepEquals,
		[]string{"ACCESS", "COMMENT", "SIZE"})
	c.Assert(barename.SortedKeywords(nil), qt.IsNil)
}
