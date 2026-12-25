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

// RemovedRows is one table a statement removes rows from that no condition of
// its own selects.
type RemovedRows struct {
	How RowRemoval
	// Table is the table that loses the rows, read through the alias or the
	// common table expression the statement names it by. It is empty where the
	// statement does not show which table that is.
	Table TableReference
}

// RowsRemoved lists the tables a statement removes rows from that no condition
// of its own selects. It reads the queries a statement holds too, since one in
// a WITH clause, in a FROM list or behind COPY may itself be a DELETE or a
// MERGE. w, sourceWords and canonical are the statement's words and its display
// form ([ptah.run/core/lintext.Statement]).
func RowsRemoved(w, sourceWords []string, canonical string) []RemovedRows {
	if deletesDuplicates(w, canonical) {
		return []RemovedRows{{How: DeletesDuplicates, Table: AlterTableReference(w, sourceWords)}}
	}
	if !slices.Contains(w, "DELETE") {
		return nil
	}
	whole := query{w: w, source: sourceWords}
	if len(sourceWords) != len(w) {
		whole.source = w
	}
	defined, rest := whole.commonTables(nil)
	removed := rest.removedRows(defined)
	if !holdsQueries(w) {
		return removed
	}
	for i := range w {
		if w[i] != "(" || i > 0 && !queryFollows(w[i-1]) {
			continue
		}
		defined, rest := whole.slice(i+1, closingParenthesis(w, i)).commonTables(defined)
		if rest.returnsRows() {
			removed = append(removed, rest.removedRows(defined)...)
		}
	}
	return removed
}

// holdsQueries reports a statement whose parentheses may hold a DELETE or a
// MERGE the server runs with it. A routine, a trigger, a rule and a plain
// EXPLAIN hold text that does not run with them.
func holdsQueries(w []string) bool {
	if len(w) == 0 {
		return false
	}
	switch w[0] {
	case "WITH", "SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "REPLACE", "COPY", "VALUES", "(":
		return true
	case "CREATE":
		_, replaces := ReplacesTable(w)
		return replaces || CreatedTableRef(w) != ""
	default:
		return false
	}
}

// queryFollows reports a word after which a parenthesis opens a query rather
// than a list of columns or arguments. A column may be called delete.
func queryFollows(word string) bool {
	switch word {
	case "AS", "MATERIALIZED", "COPY", "FROM", "JOIN", "APPLY", "USING", "(", ",":
		return true
	default:
		return false
	}
}

// removedRows reads one DELETE or MERGE. defined holds the queries of the
// common table expressions it can name.
func (q query) removedRows(defined map[string]query) []RemovedRows {
	switch {
	case HasWordPrefix(q.w, "DELETE") && !hasCondition(q.w):
		var removed []RemovedRows
		for _, target := range q.deleteTargets() {
			removed = append(removed, RemovedRows{How: DeletesEveryRow, Table: q.resolve(target, defined)})
		}
		return removed
	case HasWordPrefix(q.w, "MERGE") && q.hasDeleteArm():
		return []RemovedRows{{How: MergeDeletes, Table: definedTable(q.mergeTarget(), defined)}}
	default:
		return nil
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
