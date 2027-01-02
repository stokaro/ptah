package chddl_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chddl"
)

func TestReader_Literal_HappyPath(t *testing.T) {
	tests := []struct{ text, want string }{
		{text: "10", want: "10"},
		{text: "- 1.5e-3", want: "-1.5e-3"},
		{text: "0x10", want: "0x10"},
		{text: "7.", want: "7."},
		{text: "TRUE", want: "true"},
		{text: `'it\'s'`, want: `'it\'s'`},
	}
	for _, test := range tests {
		t.Run(test.text, func(t *testing.T) {
			c := qt.New(t)
			reader := chddl.Read("settings profile", test.text)
			got, err := reader.Literal()
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
			c.Assert(reader.Done(), qt.IsTrue)
		})
	}
}

func TestReader_Literal_FailurePath(t *testing.T) {
	for _, text := range []string{"", "10G", "abc", "-'a'", "-true", "`a`"} {
		t.Run(text, func(t *testing.T) {
			c := qt.New(t)
			_, err := chddl.Read("settings profile", text).Literal()
			c.Assert(err, qt.ErrorMatches, "syntax error in settings profile statement: expected a number, a string, true or false, found .*")
		})
	}
}

// A statement with secrets is refused without a word of it, since a secret
// written without quotes reads as a word.
func TestReadSecret_ErrorsShowNoToken(t *testing.T) {
	c := qt.New(t)
	reader := chddl.ReadSecret("named collection", "hunter2")
	_, err := reader.Literal()
	c.Assert(err, qt.ErrorMatches, "syntax error in named collection statement: expected a number, a string, true or false, found a word or a value")
	c.Assert(chddl.ReadSecret("named collection", "k = 'hunter2").Invalid(), qt.ErrorMatches, "syntax error in named collection statement: a token ClickHouse does not read")
	c.Assert(chddl.Read("settings profile", "k = 'open").Invalid(), qt.ErrorMatches, `syntax error in settings profile statement at "'open"`)
}

func TestValue(t *testing.T) {
	tests := []struct{ text, want string }{
		{text: "10000000000", want: "10000000000"},
		{text: "false", want: "false"},
		{text: "007", want: "'007'"},
		{text: "0", want: "0"},
		{text: "0.5", want: "0.5"},
		{text: "20G", want: "'20G'"},
		{text: "random", want: "'random'"},
		{text: `a\b'c`, want: `'a\\b\'c'`},
		{text: "", want: "''"},
	}
	for _, test := range tests {
		t.Run(test.text, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chddl.Value(test.text), qt.Equals, test.want)
		})
	}
}

func TestText_ReadsWhatQuoteTextWrites(t *testing.T) {
	for _, text := range []string{"", "plain", `back\slash`, "it's", "line\nbreak"} {
		t.Run(text, func(t *testing.T) {
			c := qt.New(t)
			got, ok := chddl.Text(chddl.QuoteText(text))
			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, text)
		})
	}
}

func TestQuote(t *testing.T) {
	c := qt.New(t)
	reserved := map[string]bool{"SET": true}
	c.Assert(chddl.Quote("plain_1", reserved), qt.Equals, "plain_1")
	c.Assert(chddl.Quote("set", reserved), qt.Equals, "`set`")
	c.Assert(chddl.Quote("1st", reserved), qt.Equals, "`1st`")
	c.Assert(chddl.Quote("a b", reserved), qt.Equals, "`a b`")
}
