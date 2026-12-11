package clickhousereplay_test

import (
	"fmt"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// serverWhitespace is every character outside ASCII that ClickHouse 26.11.2
// and 24.10.4 skip between tokens, measured for each character of the Unicode
// categories Zs, Zl, Zp, Cf and Cc with `SELECT 1<c>+<c>1`,
// `SELECT<c>x<c>FROM<c>db.t` and `SELECT f<c>(1)`.
var serverWhitespace = []rune{
	0x0085, 0x00a0, 0x180e, 0x2000, 0x2001, 0x2002, 0x2003, 0x2004, 0x2005, 0x2006, 0x2007, 0x2008, 0x2009, 0x200a,
	0x200b, 0x200c, 0x200d, 0x2028, 0x2029, 0x202f, 0x205f, 0x2060, 0x3000, 0xfeff,
}

// unreadCharacterPositions are the places a character the server skips hides
// a token from a reader that does not skip it, %s standing for the
// character: between FROM and a qualified name, between a function's name and
// its parenthesis, between a format name and SETTINGS or the line break that
// ends the format's line, after VALUES, and in the rows of VALUES and of
// FORMAT Values, which the server evaluates.
var unreadCharacterPositions = []struct {
	name      string
	statement string
}{
	{name: "between FROM and a qualified name", statement: "INSERT INTO ptah_dev.t SELECT * FROM%so.secret"},
	{name: "between a function and its parenthesis", statement: "INSERT INTO ptah_dev.t SELECT * FROM remote%s('127.0.0.1:9', system.one)"},
	{
		name:      "between a format name and SETTINGS",
		statement: "INSERT INTO ptah_dev.t FORMAT CSV%sSETTINGS input_format_record_errors_file_path = 'x.log'\n1",
	},
	{name: "on a format's line before its line break", statement: "INSERT INTO ptah_dev.t FORMAT CSV \t%s\n1,\"a\""},
	{name: "on a format's line before a lone carriage return", statement: "INSERT INTO ptah_dev.t FORMAT CSV \t%s\r1,\"a\""},
	{name: "after VALUES", statement: "INSERT INTO ptah_dev.t VALUES%sSETTINGS max_threads = 2 (1)"},
	{
		name:      "in a row of VALUES",
		statement: "INSERT INTO ptah_dev.t VALUES ((SELECT toString(count()) FROM remote%s('127.0.0.1:9', system.one)))",
	},
	{name: "in a row of FORMAT Values", statement: "INSERT INTO ptah_dev.t FORMAT values (4, (SELECT any(b) FROM%so.secret))"},
}

// A run that does not trust its SQL refuses each character the server skips,
// in each place it hides a token, and the other whitespace and format
// characters too: U+1680, which the server refuses, a soft hyphen, and a
// vertical tab and a form feed.
func TestGuardValidate_FailurePathUnreadCharacter(t *testing.T) {
	characters := append(slices.Clone(serverWhitespace), 0x1680, 0x00ad, '\v', '\f')
	for _, character := range characters {
		for _, position := range unreadCharacterPositions {
			t.Run(fmt.Sprintf("U+%04X %s", character, position.name), func(t *testing.T) {
				c := qt.New(t)
				statement := fmt.Sprintf(position.statement, string(character))
				wantErr := fmt.Sprintf(`clickhouse migration replay rejects U\+%04X outside a string because ClickHouse skips `+
					`some characters outside ASCII between tokens, .*; write a space, a tab or a line break in its place, `+
					`or move the character into a string literal`, character)
				scope := replay.Scope{Database: "ptah_dev"}

				c.Assert(typedSessionGuard(c).Validate(statement, scope), qt.ErrorMatches, wantErr)
				c.Assert(clickHouseGuard(c).Validate(statement, scope), qt.ErrorMatches, wantErr)
			})
		}
	}
}

// The guard reads each character the server skips as whitespace, so a
// refusal that holds on every run holds with the character in place of a
// space, on a run that trusts its SQL too.
func TestGuardValidate_FailurePathServerWhitespaceOnATrustedRun(t *testing.T) {
	statements := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{
			name:      "PARALLEL WITH",
			statement: "CREATE TABLE ptah_dev.a (n UInt64) ENGINE = Memory PARALLEL%sWITH DROP TABLE ptah_dev.b",
			wantErr:   `clickhouse migration replay rejects PARALLEL WITH.*`,
		},
		{
			name:      "a grammar setting",
			statement: "SET allow_settings_after_format_in_insert%s= 1",
			wantErr:   `clickhouse migration replay rejects allow_settings_after_format_in_insert setting because .*`,
		},
	}
	for _, character := range serverWhitespace {
		for _, statement := range statements {
			t.Run(fmt.Sprintf("U+%04X %s", character, statement.name), func(t *testing.T) {
				c := qt.New(t)

				err := typedSessionGuard(c).Validate(fmt.Sprintf(statement.statement, string(character)),
					replay.Scope{Database: "ptah_dev", TrustedSQL: true})

				c.Assert(err, qt.ErrorMatches, statement.wantErr)
			})
		}
	}
}

// A character the server skips is accepted where neither reader reads it as
// SQL: in a string literal, a quoted name, a comment and the rows of a data
// format. A run that trusts its SQL accepts it anywhere the statement is
// otherwise accepted.
func TestGuardValidate_HappyPathUnreadCharacter(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
	}{
		{name: "in a string literal", statement: "INSERT INTO ptah_dev.t VALUES ('a%sb')"},
		{name: "in a backtick name", statement: "CREATE TABLE ptah_dev.`a%sb` (n UInt64) ENGINE = MergeTree ORDER BY n"},
		{name: "in a double-quoted name", statement: "CREATE TABLE ptah_dev.\"a%sb\" (n UInt64) ENGINE = MergeTree ORDER BY n"},
		{name: "in a heredoc", statement: "INSERT INTO ptah_dev.t VALUES ($$a%sb$$)"},
		{name: "in a line comment", statement: "CREATE TABLE ptah_dev.t (n UInt64) ENGINE = MergeTree ORDER BY n -- a%sb"},
		{name: "in a block comment", statement: "CREATE TABLE ptah_dev.t /* a%sb */ (n UInt64) ENGINE = MergeTree ORDER BY n"},
		{name: "in CSV rows", statement: "INSERT INTO ptah_dev.t FORMAT CSV\n\"x\",a%sb"},
		{name: "at the start of CSV rows", statement: "INSERT INTO ptah_dev.t FORMAT CSV\n%s1,\"a\"\n2,\"b\""},
		{name: "at the start of CSV rows after spaces and a CRLF", statement: "INSERT INTO ptah_dev.t FORMAT CSV \t\r\n%s1,\"a\""},
		{name: "at the start of CSV rows after a lone carriage return", statement: "INSERT INTO ptah_dev.t FORMAT CSV\r%s1,\"a\""},
		{name: "in TSV rows on the format's line", statement: "INSERT INTO ptah_dev.t FORMAT TSV x%sy"},
		{name: "between FROM and the dev database on a trusted run", statement: "INSERT INTO ptah_dev.t SELECT * FROM%sptah_dev.s", trusted: true},
	}
	for _, character := range []rune{0x00a0, 0x200b, 0x200d, 0xfeff} {
		for _, test := range tests {
			t.Run(fmt.Sprintf("U+%04X %s", character, test.name), func(t *testing.T) {
				c := qt.New(t)
				statement := fmt.Sprintf(test.statement, string(character))

				err := typedSessionGuard(c).Validate(statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

				c.Assert(err, qt.IsNil)
			})
		}
	}
}

// ASCII whitespace between tokens is whitespace to both readers.
func TestGuardValidate_HappyPathASCIIWhitespace(t *testing.T) {
	c := qt.New(t)

	err := typedSessionGuard(c).Validate("INSERT INTO ptah_dev.t\r\n\tSELECT *  FROM ptah_dev.s", replay.Scope{Database: "ptah_dev"})

	c.Assert(err, qt.IsNil)
}
