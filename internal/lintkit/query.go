package lintkit

import (
	"maps"
	"slices"
)

// query is the words of one statement, or of a query it holds, with their
// source spelling.
type query struct{ w, source []string }

func (q query) slice(start, end int) query {
	return query{w: q.w[start:end], source: q.source[start:end]}
}

// returnsRows reports a DELETE or a MERGE written where a query stands, which
// returns the rows it changes: PostgreSQL's DELETE FROM ... RETURNING and SQL
// Server's DELETE ... OUTPUT. A column of the name DELETE in an expression is
// followed by neither.
func (q query) returnsRows() bool {
	switch {
	case HasWordPrefix(q.w, "DELETE"):
		return HasWordPrefix(q.w[1:], "FROM") || topLevelWord(q.w, "OUTPUT") > 0
	case HasWordPrefix(q.w, "MERGE"):
		return topLevelWord(q.w, "USING") > 0
	default:
		return false
	}
}

// commonTables reads the WITH clause the query starts with. It returns the
// query of each common table expression by its normalized name, those of outer
// included, and what follows the clause. A query without the clause follows
// itself.
func (q query) commonTables(outer map[string]query) (map[string]query, query) {
	if !HasWordPrefix(q.w, "WITH") {
		return outer, q
	}
	defined := maps.Clone(outer)
	if defined == nil {
		defined = make(map[string]query)
	}
	at := 1
	if HasWordPrefix(q.w[at:], "RECURSIVE") {
		at++
	}
	for {
		name, next, ok := IdentifierAt(q.w, q.source, at)
		if !ok {
			break
		}
		if next < len(q.w) && q.w[next] == "(" {
			next = closingParenthesis(q.w, next) + 1
		}
		for next < len(q.w) && slices.Contains([]string{"AS", "NOT", "MATERIALIZED"}, q.w[next]) {
			next++
		}
		if next >= len(q.w) || q.w[next] != "(" {
			break
		}
		closing := closingParenthesis(q.w, next)
		defined[name.Normalized] = q.slice(next+1, closing)
		at = min(closing+1, len(q.w))
		if at == len(q.w) || q.w[at] != "," {
			break
		}
		at++
	}
	return defined, q.fromStatement(at)
}

// fromStatement returns the query from the first word at or after at that
// starts a statement. PostgreSQL writes SEARCH and CYCLE behind a common table
// expression, and ClickHouse an expression for one.
func (q query) fromStatement(at int) query {
	depth := 0
	for i := at; i < len(q.w); i++ {
		switch q.w[i] {
		case "(":
			depth++
		case ")":
			depth--
		case "SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "REPLACE", "VALUES":
			if depth == 0 {
				return q.slice(i, len(q.w))
			}
		}
	}
	return q.slice(len(q.w), len(q.w))
}

// deleteTargets are the tables a DELETE names as the ones to delete from, an
// alias or a common table expression among them. One it cannot read is an empty
// reference.
func (q query) deleteTargets() []TableReference {
	at := 1
	for at < len(q.w) && slices.Contains([]string{"LOW_PRIORITY", "QUICK", "IGNORE"}, q.w[at]) {
		at++
	}
	at = q.skipTop(at)
	if at < len(q.w) && q.w[at] == "FROM" {
		at++
	}
	var targets []TableReference
	for {
		if at < len(q.w) && q.w[at] == "ONLY" {
			at++
		}
		target, next := TableRefAt(q.w, q.source, at)
		targets = append(targets, target)
		// MySQL takes `t.*` for a table of a multi-table DELETE, and PostgreSQL
		// `t *` for one with its descendants.
		if HasWordPrefix(q.w[next:], ".") {
			next++
		}
		if HasWordPrefix(q.w[next:], "*") {
			next++
		}
		if target.Normalized == "" || !HasWordPrefix(q.w[next:], ",") {
			return targets
		}
		at = next + 1
	}
}

// skipTop returns the index past SQL Server's TOP (n) [PERCENT] at at.
func (q query) skipTop(at int) int {
	if at >= len(q.w) || q.w[at] != "TOP" {
		return at
	}
	at++
	if at < len(q.w) && q.w[at] == "(" {
		at = closingParenthesis(q.w, at)
	}
	at = min(at+1, len(q.w))
	if at < len(q.w) && q.w[at] == "PERCENT" {
		at++
	}
	return at
}

// mergeTarget is the table a MERGE changes.
func (q query) mergeTarget() TableReference {
	at := q.skipTop(1)
	for at < len(q.w) && slices.Contains([]string{"INTO", "ONLY"}, q.w[at]) {
		at++
	}
	target, _ := TableRefAt(q.w, q.source, at)
	return target
}

// hasDeleteArm reports a MERGE with an arm that deletes: THEN DELETE, or the
// DELETE WHERE behind the assignments of Oracle's UPDATE arm. A column called
// delete stands in an assignment instead.
func (q query) hasDeleteArm() bool {
	depth := 0
	for i := 1; i < len(q.w); i++ {
		switch q.w[i] {
		case "(", "[":
			depth++
		case ")", "]":
			depth--
		case "DELETE":
			follows := i+1 < len(q.w) && q.w[i+1] == "WHERE" && !slices.Contains([]string{"=", ".", ",", "SET"}, q.w[i-1])
			if depth == 0 && (q.w[i-1] == "THEN" || follows) {
				return true
			}
		}
	}
	return false
}

// resolve reads target, a table the DELETE deletes from, through the alias its
// FROM or USING list gives a table and through a common table expression.
func (q query) resolve(target TableReference, defined map[string]query) TableReference {
	for _, listed := range q.tables() {
		if listed.alias != "" && listed.alias == target.Normalized {
			target = listed.table
			break
		}
	}
	return definedTable(target, defined)
}

// definedTable is target, or the table behind it where it names a common table
// expression: the one table its query reads, and an empty reference where the
// query reads several.
func definedTable(target TableReference, defined map[string]query) TableReference {
	common, ok := defined[target.Normalized]
	if !ok {
		return target
	}
	defined = maps.Clone(defined)
	delete(defined, target.Normalized)
	read := common.tables()
	if len(read) != 1 {
		return TableReference{}
	}
	return definedTable(read[0].table, defined)
}

// listedTable is one item of a FROM or a USING list. table is empty for a
// subquery and a function.
type listedTable struct {
	table TableReference
	alias string
}

// tables are the items of the query's own FROM and USING lists.
func (q query) tables() []listedTable {
	var listed []listedTable
	listing := false
	for i := 0; i < len(q.w); i++ {
		switch word := q.w[i]; {
		case word == "(":
			i = closingParenthesis(q.w, i)
			continue
		case word == "FROM" || word == "USING" || word == "JOIN" || word == "APPLY":
			listing = true
		case word == "," && listing:
		case slices.Contains(afterTables, word):
			listing = false
			continue
		default:
			continue
		}
		item, next := q.tableAt(i + 1)
		if item != (listedTable{}) {
			listed = append(listed, item)
		}
		i = next - 1
	}
	return listed
}

// tableAt reads the item of a FROM list at at, and returns the index past it.
func (q query) tableAt(at int) (listedTable, int) {
	for at < len(q.w) && (q.w[at] == "ONLY" || q.w[at] == "LATERAL") {
		at++
	}
	var item listedTable
	var next int
	if at < len(q.w) && q.w[at] == "(" {
		next = min(closingParenthesis(q.w, at)+1, len(q.w))
	} else {
		item.table, next = TableRefAt(q.w, q.source, at)
		if next < len(q.w) && q.w[next] == "(" {
			item.table, next = TableReference{}, min(closingParenthesis(q.w, next)+1, len(q.w))
		}
	}
	if next < len(q.w) && q.w[next] == "*" {
		next++
	}
	if next < len(q.w) && q.w[next] == "AS" {
		next++
	}
	if next < len(q.w) && !slices.Contains(afterTable, q.w[next]) && !slices.Contains(afterTables, q.w[next]) {
		if alias, past, ok := IdentifierAt(q.w, q.source, next); ok {
			item.alias, next = alias.Normalized, past
		}
	}
	return item, max(next, at)
}

// afterTables are the words that end a FROM list.
var afterTables = []string{
	"WHERE", "SET", "OUTPUT", "RETURNING", "GROUP", "HAVING", "ORDER", "LIMIT", "OPTION", "SETTINGS", "UNION", "EXCEPT",
	"INTERSECT", "WHEN", "PREWHERE", "WINDOW", "FETCH", "OFFSET", "FOR",
}

// afterTable are the words that follow a table of a FROM list and are no alias
// of it.
var afterTable = []string{
	"FROM", "USING", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "OUTER", "CROSS", "NATURAL", "STRAIGHT_JOIN", "APPLY", "ON",
	"WITH", "PARTITION", "TABLESAMPLE", "SAMPLE", "FINAL", "USE", "FORCE", "IGNORE", "IN",
}

// closingParenthesis is the index of the parenthesis that closes the one at
// w[open], or the end of the words.
func closingParenthesis(w []string, open int) int {
	depth := 0
	for i := open; i < len(w); i++ {
		switch w[i] {
		case "(":
			depth++
		case ")":
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return len(w)
}
