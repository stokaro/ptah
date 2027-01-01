package difftypes_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
)

// Each row is written and read back, and the text is pinned: only a change
// whose text would read wrongly has a longer separator.
func TestChangeText_ReadsBack(t *testing.T) {
	tests := []struct {
		name          string
		before, after string
		want          string
	}{
		{name: "two plain values", before: "1", after: "2", want: "1 -> 2"},
		{name: "a value appears", before: "", after: "x", want: " -> x"},
		{name: "a value goes", before: "x", after: "", want: "x -> "},
		{name: "two JSON expressions in brackets", before: "(doc -> 'a')", after: "(doc -> 'b')", want: "(doc -> 'a') -> (doc -> 'b')"},
		{name: "an arrow after the change", before: "1", after: "doc -> 'b'", want: "1 -> doc -> 'b'"},
		{name: "an arrow before the change", before: "doc -> 'b'", after: "1", want: "doc -> 'b' --> 1"},
		{name: "an arrow before a value that goes", before: "doc -> 'b'", after: "", want: "doc -> 'b' --> "},
		{name: "two bare JSON expressions", before: "doc -> 'a'", after: "doc -> 'b'", want: "doc -> 'a' --> doc -> 'b'"},
		{name: "a longer arrow before the change", before: "a --> b", after: "c", want: "a --> b ---> c"},
		{name: "a longer arrow after the change", before: "a", after: "b --> c", want: "a --> b --> c"},
		{name: "an arrow inside quotes", before: "'a -> b'", after: "'c'", want: "'a -> b' -> 'c'"},
		{name: "an arrow after an apostrophe", before: "it's a -> b", after: "c", want: "it's a -> b --> c"},
		{name: "a value that ends like an arrow", before: "x ->", after: "y", want: "x -> --> y"},
		{name: "a value that begins like an arrow", before: "x", after: "-> y", want: "x -> -> y"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			text := difftypes.ChangeText(test.before, test.after)
			before, after, found := difftypes.CutChange(text)

			c.Assert(text, qt.Equals, test.want)
			c.Assert(before, qt.Equals, test.before)
			c.Assert(after, qt.Equals, test.after)
			c.Assert(found, qt.IsTrue)
		})
	}
}

// A text with no separator is a value on its own, as strings.Cut answers.
func TestCutChange_WithoutASeparator(t *testing.T) {
	for _, text := range []string{"", "password update required", "a->b", "a - > b", "doc ->> 'a'", "a --- b"} {
		t.Run(text, func(t *testing.T) {
			c := qt.New(t)

			before, after, found := difftypes.CutChange(text)

			c.Assert(before, qt.Equals, text)
			c.Assert(after, qt.Equals, "")
			c.Assert(found, qt.IsFalse)
		})
	}
}

// Every pair of short values over the characters the two functions read is
// written and read back.
func TestChangeText_ReadsBackEveryShortPair(t *testing.T) {
	c := qt.New(t)
	values := []string{""}
	pieces := []string{" ", "-", ">", "'", "(", ")", " -> ", " --> ", "x"}
	for _, first := range pieces {
		values = append(values, first)
		for _, second := range pieces {
			values = append(values, first+second)
		}
	}
	for _, before := range values {
		for _, after := range values {
			text := difftypes.ChangeText(before, after)
			held, wanted, _ := difftypes.CutChange(text)
			c.Assert([]string{held, wanted}, qt.DeepEquals, []string{before, after}, qt.Commentf("%q", text))
		}
	}
}
