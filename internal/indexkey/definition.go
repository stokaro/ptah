package indexkey

import (
	"strings"

	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
)

// Definition is what a server prints for an index or a key constraint, as far
// as the catalog columns a reader selects do not say it.
type Definition struct {
	// Keys are the elements of the key list, each as printed.
	Keys []string
	// Include are the names of the INCLUDE columns, without their quotes.
	Include []string
	// NullsDistinct is false for NULLS NOT DISTINCT, true for NULLS DISTINCT,
	// and nil where the definition has neither.
	NullsDistinct *bool
}

// ReadDefinition reads the text pg_get_indexdef or pg_get_constraintdef prints
// on dialect. The clauses are found among the words outside every parenthesis,
// quote and predicate, so a column named included_in, a payload column "x,y"
// and a predicate that compares with 'nulls not distinct' are what they say
// they are.
func ReadDefinition(definition, dialect string) Definition {
	var read Definition
	tokens := significantTokens(definition, dialect)
	listed := false
	for position := 0; position < len(tokens); position++ {
		token := tokens[position]
		switch {
		case token.MatchIdentifierValue("WHERE"):
			return read
		case nullsClause(tokens[position:], "DISTINCT"):
			read.NullsDistinct = new(true)
		case nullsClause(tokens[position:], "NOT", "DISTINCT"):
			read.NullsDistinct = new(false)
		case token.MatchOperatorValue("("):
			closing := closingParen(tokens, position)
			if closing < 0 {
				return read
			}
			switch {
			case !listed:
				listed = true
				read.Keys = elements(definition, tokens[position:closing+1])
			case tokens[position-1].MatchIdentifierValue("INCLUDE"):
				read.Include = names(tokens[position+1 : closing])
			}
			position = closing
		}
	}
	return read
}

// nullsClause reports whether tokens open with NULLS and then words.
func nullsClause(tokens []lexer.Token, words ...string) bool {
	if len(tokens) <= len(words) || !tokens[0].MatchIdentifierValue("NULLS") {
		return false
	}
	for position, word := range words {
		if !tokens[position+1].MatchIdentifierValue(word) {
			return false
		}
	}
	return true
}

// closingParen is the position of the ")" that closes the "(" at open, or -1.
func closingParen(tokens []lexer.Token, open int) int {
	depth := 0
	for position := open; position < len(tokens); position++ {
		switch {
		case tokens[position].MatchOperatorValue("("):
			depth++
		case tokens[position].MatchOperatorValue(")"):
			depth--
			if depth == 0 {
				return position
			}
		}
	}
	return -1
}

// elements returns the text of each element of group, a list in parentheses.
func elements(text string, group []lexer.Token) []string {
	var list []string
	start, depth := group[0].End, 0
	for _, token := range group {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
			if depth == 0 {
				list = append(list, strings.TrimSpace(text[start:token.Start]))
			}
		case depth == 1 && token.MatchOperatorValue(","):
			list = append(list, strings.TrimSpace(text[start:token.Start]))
			start = token.End
		}
	}
	return list
}

// names returns the names in a list of columns.
func names(tokens []lexer.Token) []string {
	var list []string
	for _, token := range tokens {
		switch {
		case isDoubleQuotedIdentifier(token):
			list = append(list, sqlident.UnquoteDoubleQuoted(token.Value))
		case token.Type == lexer.TokenIdentifier:
			list = append(list, token.Value)
		}
	}
	return list
}
