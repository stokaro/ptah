package enumrebuild

import (
	"slices"
	"strings"

	"ptah.run/core/platform/identifier"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
)

// ReadsColumn reports whether expression, an expression over one table, reads
// one of columns. A function, a type, a collation, an argument and an attribute
// of a composite value may have the name of a column, and none of them is one.
//
// It answers false for an expression with a subquery: a name in it may be a
// column of another table, and the text does not say of which.
func ReadsColumn(expression string, columns []string) bool {
	if expression == "" {
		return false
	}
	var tokens []lexer.Token
	for scan := lexer.NewLexerWithOptions(expression, dialectlexer.Options("postgres")); ; {
		token := scan.NextToken()
		if token.Type == lexer.TokenEOF {
			break
		}
		if token.MatchIdentifierValue("SELECT") {
			return false
		}
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	for at := range tokens {
		if name, ok := nameAt(tokens, at); ok && slices.Contains(columns, name) && namesColumn(tokens, at) {
			return true
		}
	}
	return false
}

// nameAt is the name the token at is, folded as the server folds it.
func nameAt(tokens []lexer.Token, at int) (string, bool) {
	token := tokens[at]
	switch {
	case token.Type == lexer.TokenIdentifier:
		return identifier.ComparisonASCIIInsensitive.IdentityKey(token.Value), true
	case token.Type == lexer.TokenString && strings.HasPrefix(token.Value, `"`):
		return sqlident.UnquoteDoubleQuoted(token.Value), true
	default:
		return "", false
	}
}

// namesColumn reports whether the name that ends at the token at is a column by
// what stands around it.
func namesColumn(tokens []lexer.Token, at int) bool {
	is := func(index int, text string) bool {
		return index >= 0 && index < len(tokens) && tokens[index].Type != lexer.TokenString && strings.EqualFold(tokens[index].Value, text)
	}
	named := (is(at+1, "=") && is(at+2, ">") || is(at+1, ":") && is(at+2, "=")) && tokens[at+1].End == tokens[at+2].Start
	if is(at+1, "(") || is(at+1, ".") || is(at+1, "=>") || is(at+1, ":=") || named {
		return false
	}
	first := at
	for is(first-1, ".") {
		if _, ok := nameAt(tokens, max(first-2, 0)); !ok || first < 2 {
			return false
		}
		first -= 2
	}
	return !slices.ContainsFunc([]string{"::", ":::", ":", "AS", "COLLATE"}, func(ahead string) bool { return is(first-1, ahead) })
}
