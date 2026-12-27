package viewcheck

import (
	"strings"

	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// Trailing finds the WITH [CASCADED | LOCAL] CHECK OPTION clause that ends
// tokens, the query of a view. It returns the index of the clause's WITH and
// the level the clause names, or len(tokens) where the query ends in none.
//
// The clause is matched on tokens, as the statement's last words, with
// whitespace and comments between them skipped. A string literal or a quoted
// identifier is one token that is not a keyword, and a clause inside a
// subquery is followed by its closing parenthesis, so a query that carries
// the words anywhere else keeps them.
func Trailing(tokens []lexer.Token) (end int, withCheck, local bool) {
	const clauseWords = 4 // WITH, the level, CHECK, OPTION
	words := lastWords(tokens, clauseWords)
	none := len(tokens)
	if len(words) < 3 || !tokens[words[0]].MatchIdentifierValue("OPTION") || !tokens[words[1]].MatchIdentifierValue("CHECK") {
		return none, false, false
	}
	with := 2
	switch level := &tokens[words[2]]; {
	case level.MatchIdentifierValue("LOCAL"):
		local, with = true, 3
	case level.MatchIdentifierValue("CASCADED"):
		with = 3
	}
	if with >= len(words) || !tokens[words[with]].MatchIdentifierValue("WITH") {
		return none, false, false
	}
	return words[with], true, local
}

// Split takes the check option off body, the query a catalog keeps for a view
// of dialect with the clause in its text, and reports whether the view has one
// and whether it is the LOCAL level.
func Split(body, dialect string) (query string, withCheck, local bool) {
	tokens := tokensOf(body, dialect)
	end, withCheck, local := Trailing(tokens)
	if !withCheck {
		return body, false, false
	}
	return strings.TrimSpace(body[:tokens[end].Start]), true, local
}

// WithoutName returns body, the query of a view of dialect that ends in WITH
// CHECK OPTION CONSTRAINT name, without the name Oracle takes there, and
// reports whether body ends so.
func WithoutName(body, dialect string) (unnamed string, named bool) {
	tokens := tokensOf(body, dialect)
	words := lastWords(tokens, 2) // the name, CONSTRAINT
	if len(words) < 2 || !tokens[words[1]].MatchIdentifierValue("CONSTRAINT") {
		return body, false
	}
	if _, withCheck, _ := Trailing(tokens[:words[1]]); !withCheck {
		return body, false
	}
	return strings.TrimSpace(body[:tokens[words[1]].Start]), true
}

// lastWords are the indexes of the last tokens of a query, at most count of
// them, the last one first. White space, comments and the semicolon a source
// may keep behind the query are not among them.
func lastWords(tokens []lexer.Token, count int) []int {
	words := make([]int, 0, count)
	for i := len(tokens) - 1; i >= 0 && len(words) < count; i-- {
		if tokens[i].Type == lexer.TokenWhitespace || tokens[i].Type == lexer.TokenComment || len(words) == 0 && tokens[i].Value == ";" {
			continue
		}
		words = append(words, i)
	}
	return words
}

func tokensOf(body, dialect string) []lexer.Token {
	lexr := lexer.NewLexerWithOptions(body, dialectlexer.Options(dialect))
	var tokens []lexer.Token
	for token := lexr.NextToken(); token.Type != lexer.TokenEOF; token = lexr.NextToken() {
		tokens = append(tokens, token)
	}
	return tokens
}
