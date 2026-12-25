package lintkit

import (
	"slices"
	"strings"
)

// RowRemoval says how a statement removes rows that no condition of its own
// selects.
type RowRemoval string

const (
	// NoRemoval is a statement that removes none.
	NoRemoval RowRemoval = ""
	// DeletesEveryRow is a DELETE with no WHERE clause, or with one that is
	// true for every row.
	DeletesEveryRow RowRemoval = "delete"
	// MergeDeletes is a MERGE with a DELETE arm: THEN DELETE, or the DELETE
	// WHERE Oracle's UPDATE arm carries.
	MergeDeletes RowRemoval = "merge"
	// DeletesDuplicates is MariaDB's ALTER IGNORE TABLE that adds a key: a
	// row whose key another row holds is deleted, where the statement
	// without IGNORE fails.
	DeletesDuplicates RowRemoval = "duplicates"
)

// RemovedRows reports how a statement removes rows no condition of its own
// selects. It reads the queries of a WITH clause too, since one of them may
// itself be a DELETE. w and canonical are the statement's words and its display
// form ([ptah.run/core/lintext.Statement]).
func RemovedRows(w []string, canonical string) RowRemoval {
	if deletesDuplicates(w, canonical) {
		return DeletesDuplicates
	}
	return removedRows(w)
}

func removedRows(w []string) RowRemoval {
	for _, query := range withQueries(w) {
		if removal := removedRows(query); removal != NoRemoval {
			return removal
		}
	}
	w = afterWithClause(w)
	switch {
	case HasWordPrefix(w, "DELETE") && !hasCondition(w):
		return DeletesEveryRow
	case HasWordPrefix(w, "MERGE") && topLevelWord(w, "DELETE") >= 0:
		return MergeDeletes
	default:
		return NoRemoval
	}
}

// deletesDuplicates reports [DeletesDuplicates]. Measured on MariaDB 11.8:
// ALTER IGNORE TABLE t ADD UNIQUE (a) leaves one of three rows that hold the
// same a. The splitter reads IGNORE as another spelling of ALTER TABLE, which
// leaves it to the statement's text.
func deletesDuplicates(w []string, canonical string) bool {
	if !IsAlterTable(w) {
		return false
	}
	head, _, _ := strings.Cut(canonical, " TABLE ")
	return slices.Contains(strings.Fields(head), "IGNORE") && AnyAlterClause(w, func(clause []string) bool {
		return !HasWordPrefix(clause, "DROP") && (slices.Contains(clause, "UNIQUE") || HasWordSeq(clause, "PRIMARY", "KEY"))
	})
}

// DeletedTable is the one table a plain DELETE names, and an empty reference
// for a DELETE that joins others, or names several, and for any other
// statement.
func DeletedTable(w, sourceWords []string) TableReference {
	if !HasWordPrefix(w, "DELETE") {
		return TableReference{}
	}
	at := 1
	for at < len(w) && (w[at] == "FROM" || w[at] == "ONLY") {
		at++
	}
	ref, next := TableRefAt(w, sourceWords, at)
	if next < len(w) && w[next] != "WHERE" && w[next] != "RETURNING" {
		return TableReference{}
	}
	return ref
}

// alwaysTrue are the conditions that select every row, each as its words.
var alwaysTrue = [][]string{{"1"}, {"TRUE"}, {"1", "=", "1"}, {"'1'", "=", "'1'"}}

// afterCondition are the words that end the condition of a DELETE.
var afterCondition = []string{"LIMIT", "OPTION", "ORDER", "RETURNING", "SETTINGS"}

// hasCondition reports whether the words of a DELETE hold a WHERE of their own
// with a condition that can leave a row out. A WHERE counts only outside every
// parenthesis and bracket: one inside a subquery selects that subquery's rows,
// and [where] is a name.
func hasCondition(w []string) bool {
	where := topLevelWord(w, "WHERE")
	if where < 0 {
		return false
	}
	condition := w[where+1:]
	for _, tail := range afterCondition {
		if end := topLevelWord(condition, tail); end >= 0 {
			condition = condition[:end]
		}
	}
	for len(condition) > 2 && condition[0] == "(" && closesAtEnd(condition) {
		condition = condition[1 : len(condition)-1]
	}
	return !slices.ContainsFunc(alwaysTrue, func(always []string) bool { return slices.Equal(always, condition) })
}

// closesAtEnd reports whether the parenthesis w opens with is closed by its
// last word.
func closesAtEnd(w []string) bool {
	depth := 0
	for i, word := range w {
		switch word {
		case "(":
			depth++
		case ")":
			depth--
			if depth == 0 {
				return i == len(w)-1
			}
		}
	}
	return false
}

// topLevelWord is the index of the first word of w outside every parenthesis
// and bracket, or -1.
func topLevelWord(w []string, word string) int {
	depth := 0
	for i, candidate := range w {
		switch candidate {
		case "(", "[":
			depth++
		case ")", "]":
			depth--
		default:
			if depth == 0 && candidate == word {
				return i
			}
		}
	}
	return -1
}

// withQueries returns the words of each query the WITH clause that w starts
// with defines: what stands in the parentheses after AS, or after AS
// MATERIALIZED and AS NOT MATERIALIZED. Words that do not start with WITH
// define none.
func withQueries(w []string) [][]string {
	if !HasWordPrefix(w, "WITH") {
		return nil
	}
	var queries [][]string
	depth, start := 0, -1
	for i, word := range w {
		switch word {
		case "(":
			if depth == 0 && i > 0 && (w[i-1] == "AS" || w[i-1] == "MATERIALIZED") {
				start = i + 1
			}
			depth++
		case ")":
			depth--
			if depth != 0 {
				continue
			}
			if start >= 0 {
				queries = append(queries, w[start:i])
				start = -1
			}
			if i+1 < len(w) && w[i+1] != "," && w[i+1] != "AS" {
				return queries
			}
		}
	}
	return queries
}

// afterWithClause returns w without the WITH clause it starts with: WITH, then
// each common table expression through the parenthesis that closes its query,
// separated by commas. A parenthesis followed by AS closes a list of column
// names, not the query. Words that do not start with WITH are returned as they
// are.
func afterWithClause(w []string) []string {
	if !HasWordPrefix(w, "WITH") {
		return w
	}
	depth := 0
	for i, word := range w {
		switch word {
		case "(":
			depth++
		case ")":
			depth--
			if depth == 0 && i+1 < len(w) && w[i+1] != "," && w[i+1] != "AS" {
				return w[i+1:]
			}
		}
	}
	return nil
}
