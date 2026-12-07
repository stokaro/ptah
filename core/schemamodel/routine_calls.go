package schemamodel

import (
	"strings"

	"ptah.run/internal/lexer"
)

// bodyCode returns a routine body's code with every string literal, quoted
// name and comment replaced by a space, once for each way the body may be
// read. [buildFunctionDependencies] looks for calls in the code alone, so a
// routine that names another only inside a string or a comment does not
// depend on it. Read as a call, such a name can close a cycle with a real
// call the other way, and the cycle sends the callee after its caller.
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
func bodyCode(body string) []string {
	return []string{
		codeOnly(body, postgresQuoting),
		codeOnly(body, withDollarStrings(mysqlQuoting)),
		codeOnly(body, withDollarStrings(oracleQuoting)),
		codeOnly(body, sqlServerQuoting),
	}
}

// withDollarStrings is options with dollar-quoted strings read as strings;
// see [bodyCode].
func withDollarStrings(options lexer.Options) lexer.Options {
	options.DollarNames = false
	return options
}

// codeOnly is body read with options, with each string and comment token
// replaced by one space. The space keeps the words on either side of the
// token apart.
func codeOnly(body string, options lexer.Options) string {
	scanner := lexer.NewLexerWithOptions(body, options)
	var code strings.Builder
	code.Grow(len(body))
	for {
		token := scanner.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return code.String()
		case lexer.TokenString, lexer.TokenComment:
			code.WriteByte(' ')
		default:
			code.WriteString(token.Value)
		}
	}
}

// mysqlQuoting is how [bodyCode] reads a body the MySQL way: standard strings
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

// oracleQuoting is how [bodyCode] reads a body the Oracle way: standard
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

// sqlServerQuoting is how [bodyCode] reads a body the SQL Server way: standard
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
