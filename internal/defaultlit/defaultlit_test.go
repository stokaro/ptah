package defaultlit_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/defaultlit"
)

func TestIsSQLLiteral(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  bool
	}{
		// What the SQL parser stores, having kept the literal as written.
		{name: "a plain literal", value: `'active'`, want: true},
		{name: "an empty literal", value: `''`, want: true},
		{name: "a literal that is one escaped quote", value: `''''`, want: true},
		{name: "a literal with an escaped quote inside", value: `'it''s'`, want: true},

		// A cast makes the literal stop at something other than a quote, which
		// is why the two ends cannot be tested on their own.
		{name: "a literal carrying a cast", value: `'{}'::jsonb`, want: true},
		{name: "a cast to a two-word type", value: `'x'::character varying`, want: true},
		{name: "a cast to a parameterized type", value: `'1.5'::numeric(10,2)`, want: true},
		{name: "a cast to an array type", value: `'{}'::text[]`, want: true},

		// What a struct tag stores, which still needs quoting.
		{name: "a bare word", value: `active`, want: false},
		{name: "a bare number", value: `0`, want: false},
		{name: "a bare keyword", value: `true`, want: false},
		{name: "an empty value", value: ``, want: false},

		// Shapes that only look like literals.
		{name: "a lone quote", value: `'`, want: false},
		{name: "an unterminated literal", value: `'active`, want: false},
		{name: "a literal that never closes because every quote is doubled", value: `'''`, want: false},
		{name: "trailing text that is not a cast", value: `'x' or 1=1`, want: false},
		{name: "a cast marker with no type after it", value: `'x'::`, want: false},
		{name: "two literals", value: `'a','b'`, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(defaultlit.IsSQLLiteral(tt.value), qt.Equals, tt.want)
		})
	}
}

// quotePostgres is the escaping the dialect renderers apply, repeated here so
// the test states what Render is choosing between rather than importing a
// renderer and creating a cycle.
func quotePostgres(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func TestRenderQuotesEachValueExactlyOnce(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  string
	}{
		{
			// The measured fault: quoting this again yields '''x''', which is
			// the three-character value 'x'.
			name: "a literal is passed through", value: `'x'`, want: `'x'`,
		},
		{name: "a bare value is quoted", value: `active`, want: `'active'`},
		{name: "a bare value containing a quote is escaped", value: `it's`, want: `'it''s'`},
		{name: "a literal with a cast is passed through", value: `'{}'::jsonb`, want: `'{}'::jsonb`},
		{name: "surrounding space does not hide a literal", value: `  'x'  `, want: `'x'`},
		{name: "an empty value becomes an empty literal", value: ``, want: `''`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(defaultlit.Render(tt.value, quotePostgres), qt.Equals, tt.want)
		})
	}
}

// TestRenderIsIdempotentOnItsOwnOutput states the property the fault violated:
// rendering a value and rendering the result again have to agree, because a
// default makes a round trip through the parser on every subsequent run.
func TestRenderIsIdempotentOnItsOwnOutput(t *testing.T) {
	for _, value := range []string{`'x'`, `active`, `'{}'::jsonb`, `it's`, ``} {
		t.Run(value, func(t *testing.T) {
			c := qt.New(t)
			once := defaultlit.Render(value, quotePostgres)
			c.Assert(defaultlit.Render(once, quotePostgres), qt.Equals, once)
		})
	}
}

// TestTyped writes a number and a boolean bare where the column's type takes
// them bare, passes an existing literal through, and quotes everything else
// once: a value that is no plain number, an array's default, and any value of
// a type the table does not classify.
func TestTyped(t *testing.T) {
	tests := []struct {
		name       string
		columnType string
		value      string
		want       string
	}{
		{name: "an integer", columnType: "integer", value: "7", want: "7"},
		{name: "a sized numeric", columnType: "numeric(10,2)", value: "1.50", want: "1.50"},
		{name: "a boolean in any case", columnType: "BOOLEAN", value: "TRUE", want: "true"},
		{name: "text", columnType: "text", value: "it's", want: "'it''s'"},
		{name: "a literal already", columnType: "integer", value: "'7'", want: "'7'"},
		{name: "not a plain number", columnType: "numeric", value: "NaN", want: "'NaN'"},
		{name: "not a boolean word", columnType: "bool", value: "yes", want: "'yes'"},
		{name: "an array", columnType: "integer[]", value: "{1,2}", want: "'{1,2}'"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(defaultlit.Typed(test.columnType, test.value, quotePostgres), qt.Equals, test.want)
		})
	}
}

// TestRenderEscaped is a default on an engine that reads a backslash inside a literal as an
// escape. A literal holding one passes through, and a bare value is quoted once.
func TestRenderEscaped(t *testing.T) {
	quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
	tests := []struct {
		name  string
		value string
		want  string
	}{
		{name: "an escaped quote", value: `'it\'s;x'`, want: `'it\'s;x'`},
		{name: "a doubled quote", value: `'it''s'`, want: `'it''s'`},
		{name: "an escaped backslash ahead of the end", value: `'a\\'`, want: `'a\\'`},
		{name: "a plain literal", value: `'x'`, want: `'x'`},
		{name: "a bare value", value: `active`, want: `'active'`},
		{name: "a bare value with a quote", value: `it's`, want: `'it''s'`},
		{name: "a literal an escape leaves open", value: `'a\'`, want: `'''a\'''`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(defaultlit.RenderEscaped(test.value, quote), qt.Equals, test.want)
		})
	}
}

// TestRender_ABackslashEscapesNothing is the same text where a backslash is an ordinary
// character: `'it\'s'` closes at the quote behind the backslash, so it is no one literal.
func TestRender_ABackslashEscapesNothing(t *testing.T) {
	c := qt.New(t)
	quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

	c.Assert(defaultlit.Render(`'it\'s'`, quote), qt.Equals, `'''it\''s'''`)
}

func TestStoresText(t *testing.T) {
	tests := []struct {
		name       string
		columnType string
		want       bool
	}{
		{name: "a varchar", columnType: "varchar(30)", want: true},
		{name: "the long spelling", columnType: "character varying(30)", want: true},
		{name: "a text type in capitals", columnType: "TEXT", want: true},
		{name: "an Oracle CLOB", columnType: "CLOB", want: true},
		{name: "a ClickHouse String", columnType: "String", want: true},
		{name: "a MySQL ENUM", columnType: "enum('a','b')", want: true},
		{name: "a MySQL SET", columnType: "set('a','b')", want: true},
		{name: "an integer", columnType: "integer", want: false},
		{name: "a timestamp", columnType: "timestamp", want: false},
		{name: "a jsonb", columnType: "jsonb", want: false},
		{name: "a varbinary", columnType: "varbinary(16)", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(defaultlit.StoresText(tt.columnType), qt.Equals, tt.want)
		})
	}
}

// AsRead writes a literal the way a catalog reports it, so a bare value a
// struct tag declares on a text column reads as a string and not as an
// expression with the same characters.
func TestAsRead(t *testing.T) {
	tests := []struct {
		name, columnType, value string
		want                    string
	}{
		{name: "a bare value on a varchar", columnType: "varchar(30)", value: "1 + 2", want: "'1 + 2'"},
		{name: "a call on a text column", columnType: "text", value: "now()", want: "'now()'"},
		{name: "a quote inside the value", columnType: "text", value: "it's", want: "'it''s'"},
		{name: "spaces around the value", columnType: "text", value: " a ", want: "' a '"},
		{name: "an empty value", columnType: "varchar(8)", value: "", want: "''"},
		{name: "a literal the SQL parser kept", columnType: "varchar(30)", value: "'x'", want: "'x'"},
		{name: "a literal with a cast", columnType: "text", value: "'x'::text", want: "'x'::text"},
		{name: "a value on an enum", columnType: "enum('a','b')", value: "a", want: "'a'"},
		{name: "a number on an integer", columnType: "integer", value: "7", want: "7"},
		{name: "a date on a date column", columnType: "date", value: "2020-01-01", want: "2020-01-01"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(defaultlit.AsRead(tt.columnType, tt.value), qt.Equals, tt.want)
		})
	}
}

// Where a backslash in a string is an escape, a bare value is quoted with its
// backslashes doubled, and a value already written as a literal under that
// rule keeps its spelling.
func TestAsReadEscaped(t *testing.T) {
	tests := []struct {
		name, columnType, value string
		want                    string
	}{
		{name: "a backslash", columnType: "varchar(30)", value: `a\b`, want: `'a\\b'`},
		{name: "a backslash before a quote", columnType: "text", value: `it\'s`, want: `'it\\''s'`},
		{name: "a quote", columnType: "text", value: "it's", want: "'it''s'"},
		{name: "a literal escaped with a backslash", columnType: "String", value: `'it\'s'`, want: `'it\'s'`},
		{name: "a literal with a doubled backslash", columnType: "varchar(30)", value: `'a\\b'`, want: `'a\\b'`},
		{name: "a number on an integer", columnType: "int", value: `7`, want: `7`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(defaultlit.AsReadEscaped(tt.columnType, tt.value), qt.Equals, tt.want)
		})
	}
}

// A bit or hexadecimal string is a literal in every spelling the MySQL family
// writes, and a quoted string or a word that starts like one is not.
func TestIsBinaryString(t *testing.T) {
	rows := []struct {
		value string
		want  bool
	}{
		{"b'101'", true},
		{"B'1'", true},
		{"x'61'", true},
		{"X'6A'", true},
		{"0x61626364", true},
		{"0b101", true},
		{"0B1", true},
		{"0x", true},
		{"x''", true},
		{"b'102'", false},
		{"0b102", false},
		{"0b", false},
		{"x'6g'", false},
		{"'61'", false},
		{"0", false},
		{"x61", false},
		{"bx'1'", false},
	}
	for _, row := range rows {
		t.Run(row.value, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(defaultlit.IsBinaryString(row.value), qt.Equals, row.want)
		})
	}
}

// A hexadecimal string reads as x'..' with lower-case digits, whichever
// spelling the server reported.
func TestHexString(t *testing.T) {
	rows := []struct {
		value, want string
	}{
		{"0x7879", "x'7879'"},
		{"0X7A", "x'7a'"},
		{"X'7A'", "x'7a'"},
		{"0xabc", "x'0abc'"},
		{"x''", "x''"},
	}
	for _, row := range rows {
		t.Run(row.value, func(t *testing.T) {
			c := qt.New(t)
			got, ok := defaultlit.HexString(row.value)
			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, row.want)
		})
	}
}

func TestQuotedName_HappyPath(t *testing.T) {
	tests := []struct{ name, spelled, want string }{
		{name: "double quotes", spelled: `"new"`, want: "new"},
		{name: "empty double quotes", spelled: `""`, want: ""},
		{name: "a doubled double quote", spelled: `"a""b"`, want: `a"b`},
		{name: "backticks", spelled: "`a b`", want: "a b"},
		{name: "a doubled backtick", spelled: "`a``b`", want: "a`b"},
		{name: "brackets", spelled: "[a b]", want: "a b"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := defaultlit.QuotedName(test.spelled)

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestQuotedName_FailurePath(t *testing.T) {
	tests := []struct{ name, spelled string }{
		{name: "a bare word", spelled: "new"},
		{name: "a literal", spelled: "'new'"},
		{name: "one quote", spelled: `"`},
		{name: "two names and an operator", spelled: `"a" || "b"`},
		{name: "a name with a cast", spelled: `"a"::text`},
		{name: "two bracketed names", spelled: "[a].[b]"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := defaultlit.QuotedName(test.spelled)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}

// Each value is what SQLite 3.55 keeps for a default it reads as a string
// (stokaro/ptah#7733).
func TestSQLiteString_HappyPath(t *testing.T) {
	tests := []struct{ name, value, want string }{
		{name: "empty double quotes", value: `""`, want: `''`},
		{name: "a double-quoted word", value: `"new"`, want: `'new'`},
		{name: "a single quote inside", value: `"it's"`, want: `'it''s'`},
		{name: "a doubled double quote", value: `"a""b"`, want: `'a"b'`},
		{name: "a double-quoted keyword", value: `"NULL"`, want: `'NULL'`},
		{name: "backticks", value: "`new`", want: `'new'`},
		{name: "brackets", value: "[new]", want: `'new'`},
		{name: "a bare word", value: "current_user", want: `'current_user'`},
		{name: "a bare word outside ASCII", value: "caf\u00e9", want: "'caf\u00e9'"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := defaultlit.SQLiteString(test.value)

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestSQLiteString_FailurePath(t *testing.T) {
	tests := []struct{ name, value string }{
		{name: "nothing", value: ""},
		{name: "NULL", value: "null"},
		{name: "TRUE", value: "TRUE"},
		{name: "CURRENT_TIMESTAMP", value: "current_timestamp"},
		{name: "a literal", value: "'x'"},
		{name: "a number", value: "1"},
		{name: "a blob", value: "x'41'"},
		{name: "a call", value: "datetime('now')"},
		{name: "an operation", value: "1 + 2"},
		{name: "a concatenation of names", value: `"a" || "b"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := defaultlit.SQLiteString(test.value)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}
