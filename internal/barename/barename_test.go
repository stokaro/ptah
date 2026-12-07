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
	listed := barename.Rules{Keywords: barename.SortedKeywords([]string{"size", "user"})}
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
		{name: "a listed keyword in lower case", rules: listed, value: "user", want: false},
		{name: "a listed keyword in mixed case", rules: listed, value: "SiZe", want: false},
		{name: "the start of a listed keyword", rules: listed, value: "us", want: true},
		{name: "a listed keyword with more after it", rules: listed, value: "users", want: true},
		{name: "a name between two listed keywords", rules: listed, value: "table", want: true},
		{name: "a name after every listed keyword", rules: listed, value: "zone", want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(found, qt.IsTrue)
			c.Assert(test.rules.Bare(test.value), qt.Equals, test.want)
		})
	}
}

// TestRules_Bare_AllocatesNothing pins that the bare-name test copies
// nothing, for a name it writes bare and for a keyword in lower case: a
// comparison asks it for every table and column name it keys.
func TestRules_Bare_AllocatesNothing(t *testing.T) {
	described, found := platform.Lookup("oracle")
	oracle := barename.FromDescriptor(described)
	for _, value := range []string{"orders", "comment"} {
		t.Run(value, func(t *testing.T) {
			c := qt.New(t)

			allocations := testing.AllocsPerRun(100, func() { oracle.Bare(value) })

			c.Assert(found, qt.IsTrue)
			c.Assert(allocations, qt.Equals, float64(0))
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
