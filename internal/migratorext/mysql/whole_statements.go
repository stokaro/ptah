package mysql

import (
	"slices"

	"ptah.run/internal/lexer"
)

// wholeStatements reads which statements of the family the server undoes in
// full when it refuses them.
type wholeStatements struct {
	// atomicDDL is set where a schema statement over several objects changes
	// all of them or none, which MySQL's data dictionary gives. MariaDB takes
	// the objects one after the other: measured on 11.8, DROP TABLE of an
	// existing and a missing table drops the first and answers 1051.
	atomicDDL bool
}

// wholeStarts are the first words of the statements that run as one unit when
// they name one object. OPTIMIZE, REPAIR, LOAD, FLUSH and INSTALL are not here:
// nothing says what they leave when they fail.
var wholeStarts = []string{
	"ALTER", "CREATE", "DROP", "GRANT", "RENAME", "REVOKE", "SELECT", "SET", "TRUNCATE", "WITH",
}

// RunsWhole reports the statements of [wholeStarts]. Without atomic schema
// statements it leaves out CREATE OR REPLACE, which drops the old object first,
// and a statement that names several objects.
func (w wholeStatements) RunsWhole(tokens []lexer.Token) bool {
	if !slices.ContainsFunc(wholeStarts, tokens[0].MatchIdentifierValue) {
		return false
	}
	if w.atomicDDL {
		return true
	}
	rest := tokens[1:]
	switch {
	case startsWith(tokens, "CREATE", "OR"):
		return false
	case startsWith(tokens, "GRANT"):
		return !listsSeveral(after(rest, "TO"))
	case startsWith(tokens, "REVOKE"):
		return !listsSeveral(after(rest, "FROM"))
	case startsWith(tokens, "DROP"), startsWith(tokens, "RENAME"),
		startsWith(tokens, "CREATE", "USER"), startsWith(tokens, "CREATE", "ROLE"), startsWith(tokens, "ALTER", "USER"):
		return !listsSeveral(rest)
	default:
		return true
	}
}

func startsWith(tokens []lexer.Token, words ...string) bool {
	if len(tokens) < len(words) {
		return false
	}
	for i, word := range words {
		if !tokens[i].MatchIdentifierValue(word) {
			return false
		}
	}
	return true
}

// after returns the tokens behind the first word, or all of them where the word
// does not stand.
func after(tokens []lexer.Token, word string) []lexer.Token {
	i := slices.IndexFunc(tokens, func(token lexer.Token) bool { return token.MatchIdentifierValue(word) })
	return tokens[i+1:]
}

// listsSeveral reports whether tokens hold a comma outside parentheses.
func listsSeveral(tokens []lexer.Token) bool {
	depth := 0
	for _, token := range tokens {
		switch token.Value {
		case "(":
			depth++
		case ")":
			depth--
		case ",":
			if depth == 0 {
				return true
			}
		}
	}
	return false
}
