package mysqlreplay

import (
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// mysqlTableReferenceTargets reads the tables of the references that begin at
// start, each one past a comma or a JOIN, up to a word of stops outside every
// parenthesis. It returns them and the index where it stopped.
//
// A parenthesis holds a join or anything else. The tables of a join in
// parentheses, as in (a JOIN b ON ...), are read as any other. Every other
// parenthesis is read past whole, with its commas, JOINs and stop words: a
// derived table (SELECT ...) AS d, an index hint's list, a partition list, the
// columns of a USING and a part of a condition. A derived table names no table
// the statement writes: measured on MySQL 8.4.13 and MariaDB 11.8.10, an
// UPDATE or a DELETE of one fails with error 1288.
//
// An ODBC escape wraps a reference in braces, as in { OJ a LEFT JOIN b ON ...
// }, and the server writes the table inside. MariaDB takes any word after the
// brace and MySQL only OJ, so the word after it is read past. An index hint or
// a FOR SYSTEM_TIME clause after a table is read past whole, since its words
// FOR, ORDER, GROUP and FROM do not end the list. A word that is part of a
// name is never a stop or a JOIN; see [mysqlstored.InName].
func mysqlTableReferenceTargets(tokens []lexer.Token, start int, stops ...string) ([][]string, int) {
	var targets [][]string
	expectTarget := true
	joins := 0 // the joins in parentheses that are open
	for index := start; index < len(tokens); index++ {
		if !expectTarget && isClauseWord(tokens, index, "USE", "IGNORE", "FORCE", "FOR") {
			if end, ok := referenceModifierEnd(tokens, index); ok {
				index = end - 1
				continue
			}
		}
		if joins == 0 && isClauseWord(tokens, index, stops...) {
			return targets, index
		}
		switch token := tokens[index]; {
		case token.MatchOperatorValue("(") && expectTarget && !isQueryGroup(tokens, index):
			joins++
		case token.MatchOperatorValue("("):
			index += groupEnd(tokens[index:]) - 1
			expectTarget = false
		case token.MatchOperatorValue(")"):
			joins = max(joins-1, 0)
			expectTarget = false
		case token.MatchOperatorValue(",") || isClauseWord(tokens, index, "JOIN", "STRAIGHT_JOIN"):
			expectTarget = true
		case !expectTarget:
		case token.MatchOperatorValue("{"):
			index++ // the word of an ODBC escape, such as OJ
		default:
			if target, next := replay.QualifiedIdentifierAt(tokens, index); len(target) > 0 {
				targets = append(targets, target)
				expectTarget = false
				index = next - 1
			}
		}
	}
	return targets, len(tokens)
}

// isQueryGroup reports whether the parenthesis at open holds a query, as a
// derived table's does, rather than a join: it begins with SELECT, WITH or a
// table value constructor, TABLE or VALUES, or it begins with a parenthesized
// query that a UNION, EXCEPT or INTERSECT continues. SELECT, WITH, TABLE and
// VALUES are reserved on both servers, so none of them is a table's name.
func isQueryGroup(tokens []lexer.Token, open int) bool {
	switch {
	case isClauseWord(tokens, open+1, "SELECT", "WITH", "VALUES", "TABLE"):
		return true
	case !isOperatorAt(tokens, open+1, "("):
		return false
	}
	depth := 0
	for index, end := open, open+groupEnd(tokens[open:]); index < end; index++ {
		switch {
		case tokens[index].MatchOperatorValue("("):
			depth++
		case tokens[index].MatchOperatorValue(")"):
			depth--
		case depth == 1 && isClauseWord(tokens, index, "UNION", "EXCEPT", "INTERSECT"):
			return true
		}
	}
	return false
}
