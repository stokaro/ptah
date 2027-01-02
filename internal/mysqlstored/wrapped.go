package mysqlstored

import "ptah.run/internal/lexer"

// Wrapped returns the index of the first token of the statement tokens runs
// inside itself, and false when it runs none. Measured on MariaDB 11.8.9,
// both of these run the statement they hold:
//
//   - SET STATEMENT var = value [, ...] FOR statement runs statement with the
//     variables set for its duration;
//   - ANALYZE [FORMAT = name] statement runs a SELECT, INSERT, UPDATE, DELETE
//     or REPLACE and reports how it ran. ANALYZE TABLE is maintenance and holds
//     no statement.
//
// MySQL has neither form. Its EXPLAIN ANALYZE runs a SELECT and, measured on
// MySQL 8.4.13, leaves the rows of an UPDATE as they were, so it holds no
// statement here. [Read] reads the definition a SET STATEMENT holds, and the
// replay guard reads either held statement as its own.
func Wrapped(tokens []lexer.Token) (int, bool) {
	switch {
	case lexer.KeywordsAt(tokens, 0, "SET") && lexer.KeywordsAt(tokens, 1, "STATEMENT"):
		return statementAfterFor(tokens)
	case lexer.KeywordsAt(tokens, 0, "ANALYZE"):
		return analyzedStatement(tokens)
	default:
		return 0, false
	}
}

// statementAfterFor is the statement after the first FOR outside parentheses
// in a SET STATEMENT: a value is an expression, and only a subquery in
// parentheses or a name, as in the variable @for, can hold the word.
func statementAfterFor(tokens []lexer.Token) (int, bool) {
	depth := 0
	for index := 2; index < len(tokens)-1; index++ {
		switch {
		case tokens[index].MatchOperatorValue("("):
			depth++
		case tokens[index].MatchOperatorValue(")"):
			depth = max(depth-1, 0)
		case depth == 0 && lexer.KeywordsAt(tokens, index, "FOR") && !InName(tokens, index):
			return index + 1, true
		}
	}
	return 0, false
}

// InName reports whether the token at at is part of a name rather than a word
// of the statement: it follows a dot directly, as order does in s.order, or it
// follows @ directly, as in the variable @order. Measured on MySQL 8.4.13 and
// MariaDB 11.8.10, both take a reserved word in either place, so a reader that
// takes one for a keyword ends a clause the server goes on with.
//
// A space after the dot or the @ makes the word a keyword again: both servers
// refuse s. order, and an account host may end in a dot, so in GRANT PROXY ON
// u@localhost. TO v the word TO is the statement's.
func InName(tokens []lexer.Token, at int) bool {
	if at <= 0 || at >= len(tokens) {
		return false
	}
	before := tokens[at-1]
	return (before.MatchOperatorValue(".") || before.MatchOperatorValue("@")) && before.End == tokens[at].Start
}

// analyzedStatement is the statement an ANALYZE runs, after an optional
// FORMAT = name. ANALYZE TABLE, TABLES, NO_WRITE_TO_BINLOG or LOCAL is the
// table maintenance statement, which runs no other.
func analyzedStatement(tokens []lexer.Token) (int, bool) {
	at := 1
	switch {
	case at >= len(tokens), lexer.KeywordsAt(tokens, at, "TABLE"), lexer.KeywordsAt(tokens, at, "TABLES"),
		lexer.KeywordsAt(tokens, at, "NO_WRITE_TO_BINLOG"), lexer.KeywordsAt(tokens, at, "LOCAL"):
		return 0, false
	case lexer.KeywordsAt(tokens, at, "FORMAT"):
		at += 3
	}
	if at >= len(tokens) {
		return 0, false
	}
	return at, true
}
