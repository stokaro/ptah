package lexer_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lexer"
)

// clickHouseStrings are the options ClickHouse decodes a string with.
var clickHouseStrings = lexer.Options{BackslashEscapes: true, ControlAndHexEscapes: true}

// Each row is what ClickHouse 26.11 and 24.10 store for the literal, read back
// with hex(): a hex escape is one byte, the control escapes name control
// characters, \N is nothing, the backslash drops before a quote, a slash, an
// equals sign, a backslash and a control byte, and stays before anything else,
// DEL among them.
func TestStringValue_ControlAndHexEscapes_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		literal string
		want    string
	}{
		{name: "a hex escape", literal: `'^fr\x5ft$'`, want: "^fr_t$"},
		{name: "upper case hex digits", literal: `'\x4A\x4a'`, want: "JJ"},
		{name: "the control escapes", literal: `'\a\b\e\f\n\r\t\v\0'`, want: "\a\b\x1b\f\n\r\t\v\x00"},
		{name: "a backslash escape that stands for nothing", literal: `'a\Nb'`, want: "ab"},
		{name: "characters the backslash drops before", literal: `'\\\'\"` + "\\`" + `\/\='`, want: "\\'\"`/="},
		{name: "a control byte after the backslash", literal: "'\\\x01'", want: "\x01"},
		{name: "characters the backslash stays before", literal: `'\z\%\:\_'`, want: `\z\%\:\_`},
		{name: "DEL after the backslash", literal: "'\\\x7f'", want: "\\\x7f"},
		{name: "a doubled quote", literal: `'it''s'`, want: "it's"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := lexer.StringValue(test.literal, clickHouseStrings)

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// A hex escape without two hexadecimal digits is refused: the server refuses
// one cut short by the closing quote, and reads two other characters as a byte
// that differs by release line.
func TestStringValue_ControlAndHexEscapes_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		literal string
	}{
		{name: "one digit", literal: `'\x5'`},
		{name: "no digit", literal: `'\x'`},
		{name: "digits that are not hexadecimal", literal: `'\xZZ'`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := lexer.StringValue(test.literal, clickHouseStrings)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}
