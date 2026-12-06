package lexer

// routineSource follows a statement far enough to tell where a dollar sign
// opens the source of a routine in another language; see
// [Options.RoutineSourceDollarQuotes]. The zero value stands before the first
// token of a statement.
type routineSource struct {
	// begun reports a token of the statement other than whitespace and
	// comments.
	begun bool
	// create reports a statement that begins with CREATE.
	create bool
	// routine reports FUNCTION or PROCEDURE in a CREATE statement.
	routine bool
	// external reports LANGUAGE and a name other than SQL in a routine,
	// outside any parenthesis.
	external bool
	// depth is how many parentheses are open, so a parameter named language
	// and a CAST(x AS ...) are not read as the routine's own clauses.
	depth int
	// previous is the last token other than whitespace and comments.
	previous Token
}

// observe moves the state past token. A semicolon ends the statement, so a
// semicolon inside a compound body starts the state again too: the source of
// a routine in another language is one string, and no such routine has a
// compound body.
func (s *routineSource) observe(token Token) {
	switch token.Type {
	case TokenWhitespace, TokenComment:
		return
	case TokenSemicolon:
		*s = routineSource{}
		return
	}
	if !s.begun {
		s.begun, s.create = true, token.MatchIdentifierValue("CREATE")
	}
	switch {
	case token.MatchOperatorValue("("):
		s.depth++
	case token.MatchOperatorValue(")"):
		s.depth--
	case s.create && (token.MatchIdentifierValue("FUNCTION") || token.MatchIdentifierValue("PROCEDURE")):
		s.routine = true
	case s.routine && s.depth == 0 && s.previous.MatchIdentifierValue("LANGUAGE") && token.Type == TokenIdentifier &&
		!token.MatchIdentifierValue("SQL"):
		s.external = true
	}
	s.previous = token
}

// opensSource reports whether a dollar quote at the next token is the source
// of a routine in another language: the routine named its language, and the
// last token is an AS outside any parenthesis.
func (s *routineSource) opensSource() bool {
	return s.external && s.depth == 0 && s.previous.MatchIdentifierValue("AS")
}
