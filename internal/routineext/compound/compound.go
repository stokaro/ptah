// Package compound reads compound-statement boundaries shared by the
// compound routine owner and the permissive SQL function grammar.
package compound

import (
	"ptah.run/internal/lexer"
)

// ScalarIF distinguishes IF(...) expressions from IF ... THEN blocks. The
// fragment is read with options, the lexer options of the dialect the routine
// is written in, so a comment that holds a parenthesis or a quote ends where the
// dialect ends it.
func ScalarIF(fragment string, options lexer.Options) bool {
	l := lexer.NewLexerWithOptions(fragment, options)
	tok := nextNonTriviaToken(l)
	if !tok.MatchOperatorValue("(") {
		return false
	}

	depth := 1
	for depth > 0 {
		tok = l.NextToken()
		switch {
		case tok.Type == lexer.TokenEOF:
			return true
		case tok.MatchOperatorValue("("):
			depth++
		case tok.MatchOperatorValue(")"):
			depth--
		}
	}

	tok = nextNonTriviaToken(l)
	return !tok.MatchIdentifierValue("THEN")
}

func nextNonTriviaToken(l *lexer.Lexer) lexer.Token {
	for {
		tok := l.NextToken()
		if tok.Type != lexer.TokenWhitespace && tok.Type != lexer.TokenComment {
			return tok
		}
	}
}

// OpensBlock reports whether keyword, a word read in a compound statement,
// opens a block that an END closes. The statement is a MySQL routine body or
// an SQL-standard BEGIN ATOMIC function body. rest is the text after the
// keyword, read with options, the lexer options of the dialect the body is
// written in.
//
// An IF and a REPEAT also stand inside a statement, where they open nothing:
// the functions IF(a, b, c) and REPEAT(s, n), and the IF of the guard IF
// EXISTS or IF NOT EXISTS, as in DROP TEMPORARY TABLE IF EXISTS tmp, which is
// followed by a name. An IF EXISTS or IF NOT EXISTS followed by a parenthesis
// is the IF statement whose condition is an EXISTS subquery. A REPEAT
// statement whose first statement starts with a parenthesis reads as the
// function. Counted as blocks, either kind of word leaves a body the END of a
// block that is not open: MySQL 26.10 bodies that call REPEAT() or guard a
// DROP with IF EXISTS, and a PostgreSQL BEGIN ATOMIC body that calls repeat(),
// are refused as unterminated (stokaro/ptah#7254, stokaro/ptah#7255,
// stokaro/ptah#7258).
//
// Every reader that follows such a body's blocks asks this one predicate, so
// none of them reads a block another does not see. Every other keyword is
// answered true.
func OpensBlock(keyword, rest string, options lexer.Options) bool {
	switch keyword {
	case "IF":
		return !ScalarIF(rest, options) && !existsGuard(rest, options)
	case "REPEAT":
		next := nextNonTriviaToken(lexer.NewLexerWithOptions(rest, options))
		return !next.MatchOperatorValue("(")
	default:
		return true
	}
}

// existsGuard reports whether the text after an IF is EXISTS or NOT EXISTS
// followed by a name rather than by a parenthesis.
func existsGuard(rest string, options lexer.Options) bool {
	l := lexer.NewLexerWithOptions(rest, options)
	tok := nextNonTriviaToken(l)
	if tok.MatchIdentifierValue("NOT") {
		tok = nextNonTriviaToken(l)
	}
	if !tok.MatchIdentifierValue("EXISTS") {
		return false
	}
	after := nextNonTriviaToken(l)
	return !after.MatchOperatorValue("(")
}

// TrackKeyword advances block and CASE depths and recognizes END trailers.
// Its caller asks [OpensBlock] first and passes no IF or REPEAT that opens
// nothing.
func TrackKeyword(keyword string, blockDepth, caseDepth *int, pendingEndTrailer *bool) {
	if *pendingEndTrailer {
		*pendingEndTrailer = false
		if isRoutineEndTrailerKeyword(keyword) {
			return
		}
	}

	switch keyword {
	case "BEGIN", "IF", "LOOP", "REPEAT", "WHILE":
		(*blockDepth)++
	case "CASE":
		(*caseDepth)++
	case "END":
		if *caseDepth > 0 {
			(*caseDepth)--
		} else if *blockDepth > 0 {
			(*blockDepth)--
		}
		*pendingEndTrailer = true
	}
}

func isRoutineEndTrailerKeyword(keyword string) bool {
	switch keyword {
	case "CASE", "IF", "LOOP", "REPEAT", "WHILE":
		return true
	default:
		return false
	}
}
