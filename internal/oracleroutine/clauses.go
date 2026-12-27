package oracleroutine

import (
	"cmp"
	"slices"
)

// headerClauses are the words that open a clause of a routine's header between
// the signature and IS or AS.
var headerClauses = []string{
	"AUTHID", "DETERMINISTIC", "PARALLEL_ENABLE", "RESULT_CACHE", "PIPELINED",
	"AGGREGATE", "ACCESSIBLE", "SHARING", "DEFAULT", "SQL_MACRO",
}

// modeledClauses are the clauses of [headerClauses] a routine of the schema
// model states: its security and its volatility.
var modeledClauses = []string{"AUTHID", "DETERMINISTIC"}

// clauseNames are the clauses that take a second word.
var clauseNames = map[string]string{
	"ACCESSIBLE": "ACCESSIBLE BY", "AGGREGATE": "AGGREGATE USING", "DEFAULT": "DEFAULT COLLATION",
}

// OpensHeaderClause reports whether word, in upper case, opens a clause of a
// routine's header, and so also ends a function's return type, which may be
// several words, such as TIMESTAMP WITH TIME ZONE.
func OpensHeaderClause(word string) bool {
	return slices.Contains(headerClauses, word)
}

// UnmodeledClauses names what the header of source, a routine's text as
// ALL_SOURCE stores it, states beside the clauses the schema model holds: each
// other clause by the words that open it, a parameter's NOCOPY, and a default
// value of a parameter. A name is given once, in the order the header has
// them.
func UnmodeledClauses(source string) []string {
	var clauses []string
	for word := range words(source) {
		clause := word.text
		switch {
		case word.endsHeader():
			return clauses
		case word.depth == 0 && OpensHeaderClause(clause) && !slices.Contains(modeledClauses, clause):
			clause = cmp.Or(clauseNames[clause], clause)
		case word.depth == 1 && clause == "NOCOPY":
		case word.depth == 1 && (clause == ":=" || clause == "DEFAULT"):
			clause = "a default value of a parameter"
		default:
			continue
		}
		if !slices.Contains(clauses, clause) {
			clauses = append(clauses, clause)
		}
	}
	// Without the end of the header the words may be the body's.
	return nil
}
