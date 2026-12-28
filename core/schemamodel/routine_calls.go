package schemamodel

import (
	"strings"

	"ptah.run/core/platform/identifier"
	"ptah.run/internal/lexer"
)

// scanCalls visits names followed by an opening parenthesis in SQL code.
// Whitespace and comments can separate a name from the parenthesis.
// Quoted identifiers keep their case and strings never contribute calls.
//
// The model does not say which engine a routine is for, so the body is read
// the way the PostgreSQL family, the MySQL family, Oracle and SQL Server read
// it, and a call any reading finds is a call. The readings differ on a
// backslash in a string, which ends 'a\' for PostgreSQL and escapes the quote
// for MySQL, on # and on nested block comments, on Oracle's q'[...]' strings,
// and on SQL Server's [bracketed] names, in which a quote is a character.
// Taking the union means a string or a comment one reading closes early, or
// opens where another reads a name, cannot hide a real call after it.
//
// The MySQL and Oracle readings depart from their engines' lexer modes in one
// respect: they read $tag$...$tag$ as a dollar-quoted string, where both
// engines read $ as a name character. Read their way, every dollar-quoted
// string of a PostgreSQL body is code, and the union would count each name in
// it as a call. The cost falls on a body that writes a name as $word$: the
// text up to the next $word$ is read as a string.
func scanCalls(text string, visit func(string)) {
	if !strings.Contains(text, "(") {
		return
	}
	for _, options := range []lexer.Options{postgresQuoting, withDollarStrings(mysqlQuoting), withDollarStrings(oracleQuoting), sqlServerQuoting} {
		scanCallTokens(text, options, visit)
	}
}

// withDollarStrings is options with dollar-quoted strings read as strings;
// see [scanCalls].
func withDollarStrings(options lexer.Options) lexer.Options {
	options.DollarNames = false
	return options
}

func scanCallTokens(text string, options lexer.Options, visit func(string)) {
	scanner := lexer.NewLexerWithOptions(text, options)
	var schema, name string
	for {
		token := scanner.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return
		case lexer.TokenComment, lexer.TokenWhitespace:
			continue
		}
		switch token.Value {
		case ".":
			schema, name = name, ""
		case "(":
			if name != "" {
				if schema != "" {
					name = schema + "." + name
				}
				visit(name)
			}
			schema, name = "", ""
		default:
			if name != "" {
				schema = ""
			}
			name = callIdentifier(token)
			if name == "" {
				schema = ""
			}
		}
	}
}

func callIdentifier(token lexer.Token) string {
	if token.Type == lexer.TokenIdentifier {
		return identifier.ComparisonASCIIInsensitive.IdentityKey(token.Value)
	}
	value := token.Value
	if token.Type == lexer.TokenString && len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"' {
		return strings.ReplaceAll(value[1:len(value)-1], `""`, `"`)
	}
	return ""
}

// mysqlQuoting is how [scanCalls] reads a body the MySQL way: standard strings
// in which a backslash escapes the next character, # and -- line comments, and
// executable /*! comments, whose text the server runs. It is the lexer mode
// internal/dialectlexer gives MySQL, and a test pins the two together.
var mysqlQuoting = lexer.Options{
	StandardStrings:                true,
	BackslashEscapes:               true,
	RequireWhitespaceAfterDashDash: true,
	ExecutableComments:             lexer.ExecutableCommentsMySQL,
	LineCommentsDeclared:           true,
	LineComments:                   []string{"#"},
	LineCommentsEndAtLineFeed:      true,
	LiteralBacktickBackslashes:     true,
	DollarNames:                    true,
	RoutineSourceDollarQuotes:      true,
	DigitLeadingNames:              true,
	NonASCIINames:                  true,
}

// oracleQuoting is how [scanCalls] reads a body the Oracle way: standard
// strings, -- line comments, q'[...]' strings with a delimiter of the
// author's choosing, and $ and # as name characters, so a call to a#b is one
// name. It is the lexer mode internal/dialectlexer gives Oracle, and a test
// pins the two together.
var oracleQuoting = lexer.Options{
	StandardStrings:      true,
	LineCommentsDeclared: true,
	AlternativeQuoting:   true,
	DollarNames:          true,
	NameChars:            "$#",
}

// sqlServerQuoting is how [scanCalls] reads a body the SQL Server way: standard
// strings, [bracketed] names, -- line comments with no # comment, and nested
// block comments. It is the lexer mode internal/dialectlexer gives SQL Server,
// and a test pins the two together.
var sqlServerQuoting = lexer.Options{
	StandardStrings:      true,
	BracketIdentifiers:   true,
	LineCommentsDeclared: true,
	DisableHashComments:  true,
	NestedBlockComments:  true,
}
