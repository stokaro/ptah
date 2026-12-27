package schemamodel

import (
	"strings"

	"ptah.run/internal/lexer"
)

// lowerOutsideQuotes lowercases the unquoted words of a routine's argument list
// or return clause, the way PostgreSQL folds an unquoted type or name, and
// keeps every quoted span as written.
//
// A string literal keeps its case because the server keeps it: `DEFAULT 'X'`
// and `DEFAULT 'x'` are two defaults, and a call that leaves the argument out
// gets the one the author wrote. Lowercasing the whole list would plan `'x'`
// for a declared `'X'` (stokaro/ptah#3673). A quoted identifier keeps its case
// for the same reason: `"Total"` and `total` are two names.
//
// The quoting rules are PostgreSQL's, read by the lexer the statement splitter
// uses: single-quoted strings with or without the E prefix, dollar quotes and
// double-quoted identifiers. A comment is kept as written too.
//
// The N in front of a string keeps its case, since SQL Server takes N'x' and
// answers "Incorrect syntax near 'x'" to n'x'.
//
// Oracle's alternative-quoted literal, q'[it's]', is kept whole where one is
// closed: read by PostgreSQL's rules, it ends at the apostrophe inside it.
func lowerOutsideQuotes(text string) string {
	scanner := lexer.NewLexerWithOptions(text, postgresQuoting)
	var folded strings.Builder
	folded.Grow(len(text))
	word := ""
	for {
		token := scanner.NextToken()
		if strings.HasPrefix(token.Value, "'") && (strings.EqualFold(word, "q") || strings.EqualFold(word, "nq")) {
			start := token.Start - len(word)
			if literal := alternativeQuoted(text[start:]); literal != "" {
				folded.WriteString(literal)
				text = text[start+len(literal):]
				scanner = lexer.NewLexerWithOptions(text, postgresQuoting)
				word = ""
				continue
			}
		}
		if word != "N" || !strings.HasPrefix(token.Value, "'") {
			word = strings.ToLower(word)
		}
		folded.WriteString(word)
		word = ""
		switch token.Type {
		case lexer.TokenEOF:
			return folded.String()
		case lexer.TokenString, lexer.TokenComment:
			folded.WriteString(token.Value)
		default:
			word = token.Value
		}
	}
}

// alternativeQuoted is the alternative-quoted literal text starts with, q'[...]'
// or nq'[...]', and empty where it starts with none that is closed.
func alternativeQuoted(text string) string {
	token := lexer.NewLexerWithOptions(text, oracleQuoting).NextToken()
	if _, ok := lexer.StringValue(token.Value, oracleQuoting); !ok {
		return ""
	}
	return token.Value
}

// postgresQuoting is how lowerOutsideQuotes reads quotes: PostgreSQL's
// standard strings, E-strings, dollar quotes, positional parameters, string
// constants and nested comments, which is the lexer mode internal/dialectlexer gives PostgreSQL. A
// test pins the two together.
var postgresQuoting = lexer.Options{
	StandardStrings:           true,
	PostgreSQLEscapeStrings:   true,
	PostgreSQLStringConstants: true,
	NestedBlockComments:       true,
	LineCommentsDeclared:      true,
	DollarParameters:          true,
}
