package flagvalue_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/flagvalue"
)

type policy string

func TestOneOf_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name  string
		value string
		want  policy
	}{
		{name: "as listed", value: "json", want: "json"},
		{name: "upper case", value: "JSON", want: "json"},
		{name: "surrounding space", value: " Json\t", want: "json"},
		{name: "a hyphenated word", value: "GitHub-Actions", want: "github-actions"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := flagvalue.OneOf[policy]("format", test.value, "text", "json", "github-actions")

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestOneOf_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name     string
		value    string
		accepted []string
		want     string
	}{
		{name: "one word", value: "yaml", accepted: []string{"json-schema"},
			want: `invalid --format value "yaml": expected json-schema`},
		{name: "two words", value: "yaml", accepted: []string{"text", "json"},
			want: `invalid --format value "yaml": expected text or json`},
		{name: "three words", value: "yaml", accepted: []string{"text", "json", "html"},
			want: `invalid --format value "yaml": expected text, json, or html`},
		{name: "empty", value: "", accepted: []string{"text", "json"},
			want: `invalid --format value "": expected text or json`},
		{name: "a prefix", value: "js", accepted: []string{"text", "json"},
			want: `invalid --format value "js": expected text or json`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := flagvalue.OneOf("format", test.value, test.accepted...)

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(got, qt.Equals, "")
		})
	}
}

func TestOptional(t *testing.T) {
	t.Run("empty selects the default", func(t *testing.T) {
		c := qt.New(t)

		got, err := flagvalue.Optional[policy]("split", " ", "none", "none", "table")

		c.Assert(err, qt.IsNil)
		c.Assert(got, qt.Equals, policy("none"))
	})

	t.Run("a word is read in any letter case", func(t *testing.T) {
		c := qt.New(t)

		got, err := flagvalue.Optional[policy]("split", "TABLE", "none", "none", "table")

		c.Assert(err, qt.IsNil)
		c.Assert(got, qt.Equals, policy("table"))
	})

	t.Run("another word is refused", func(t *testing.T) {
		c := qt.New(t)

		_, err := flagvalue.Optional[policy]("split", "schema", "none", "none", "table")

		c.Assert(err, qt.ErrorMatches, `invalid --split value "schema": expected none or table`)
	})
}

func TestIs(t *testing.T) {
	c := qt.New(t)

	c.Assert(flagvalue.Is(" JSON ", "json"), qt.IsTrue)
	c.Assert(flagvalue.Is("jsonl", "json"), qt.IsFalse)
	c.Assert(flagvalue.Is("", "json"), qt.IsFalse)
}
