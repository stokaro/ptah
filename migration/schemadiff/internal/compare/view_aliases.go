package compare

import (
	"regexp"
	"slices"
	"strings"

	"ptah.run/internal/lexer"
)

// bareWord is a name written without quotes in a body whose case is folded.
var bareWord = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// stripDefaultAggregateAliases is body without the alias of each select-list
// expression that is one call of an aggregate and is named after it, such as
// count(id) as count, where dialect's server gives the column that name itself
// ([descriptor.Comparison.AggregateNamesColumn]). Any other server names the
// column after the text of the expression, so there the alias renames it. A
// comparison with no dialect has no server to say, and leaves the alias out.
func stripDefaultAggregateAliases(body, dialect string) string {
	if dialect != "" && !comparisonOf(dialect).AggregateNamesColumn {
		return body
	}
	tokens := viewTokens(body, dialect)
	starts := selectItemStarts(tokens)
	var edits []bodyEdit
	for i := range tokens {
		if !starts[i] || !isWord(tokens, i, "count", "sum", "avg", "min", "max") || !isOperator(tokens, i+1, "(") {
			continue
		}
		closing := matchingParenthesis(tokens, i+1)
		if closing < 0 || !isWord(tokens, closing+1, "as") || !isWord(tokens, closing+2, tokens[i].Value) || !endsSelectItem(tokens, closing+3) {
			continue
		}
		edits = append(edits, bodyEdit{start: tokens[closing].End, end: tokens[closing+2].End})
	}
	return applyEdits(body, edits)
}

// stripDefaultColumnAliases is body without each alias that repeats the name it
// follows, where that name is a whole select-list expression or a whole
// relation: t.id as id is t.id, and from t as t is from t. The b of a - b as b
// is an operand, and the alias names a column that has another name without it.
func stripDefaultColumnAliases(body, dialect string) string {
	tokens := viewTokens(body, dialect)
	var edits []bodyEdit
	for i := range tokens {
		if !isWord(tokens, i, "as") || i == 0 || i+1 >= len(tokens) || tokens[i-1].Value != tokens[i+1].Value ||
			!bareWord.MatchString(tokens[i-1].Value) || isOperator(tokens, i+2, "(") {
			continue
		}
		start := i - 1
		for isOperator(tokens, start-1, ".") && start >= 2 && tokens[start-2].Type == lexer.TokenIdentifier {
			start -= 2
		}
		if !opensName(tokens, start-1) {
			continue
		}
		edits = append(edits, bodyEdit{start: tokens[i-1].End, end: tokens[i+1].End})
	}
	return applyEdits(body, edits)
}

// opensName reports whether a select-list expression or a relation starts after
// the token at index.
func opensName(tokens []lexer.Token, index int) bool {
	if isWord(tokens, index, "select", "all", "distinct", "distinctrow", "high_priority", "straight_join",
		"sql_small_result", "sql_big_result", "sql_buffer_result", "sql_no_cache", "sql_calc_found_rows",
		"from", "join", "update", "into", "table", "only", "lateral") || isOperator(tokens, index, ",") {
		return true
	}
	// The end of DISTINCT ON (...).
	if !isOperator(tokens, index, ")") {
		return false
	}
	open := slices.IndexFunc(tokens[:index], func(token lexer.Token) bool { return token.MatchOperatorValue("(") })
	for ; open >= 0 && open < index; open++ {
		if isOperator(tokens, open, "(") && matchingParenthesis(tokens, open) == index {
			return isWord(tokens, open-1, "on") && isWord(tokens, open-2, "distinct")
		}
	}
	return false
}

// withoutServerNames is held, the body of a stored view, without the names the
// server gave to the select-list expressions that declared names no column of,
// where dialect's server writes one there: MySQL and MariaDB store
// `SELECT count(id) FROM t` as select count(`t`.`id`) AS `count(id)` from `t`,
// the text of the expression as the statement has it.
//
// The two select lists are read side by side, and a name is left out where the
// declaration has no alias in the same place and spells the expression as the
// name does. So the name of an expression the declaration changed stays, and
// so does an alias the stored view was created with.
func withoutServerNames(held, declared, dialect string) string {
	if !comparisonOf(dialect).ViewExpressionsRewritten || !strings.Contains(held, "`") {
		return held
	}
	heldTokens, declaredTokens := viewTokens(held, dialect), viewTokens(declared, dialect)
	heldItems, declaredItems := selectExpressions(heldTokens), selectExpressions(declaredTokens)
	if len(heldItems) != len(declaredItems) {
		return held
	}
	var edits []bodyEdit
	for i, item := range heldItems {
		stated := declaredItems[i]
		if item.alias < 0 || stated.alias >= 0 || stated.end <= stated.start {
			continue
		}
		name := unquotedName(held[heldTokens[item.alias].Start:heldTokens[item.alias].End])
		if name == declared[declaredTokens[stated.start].Start:declaredTokens[stated.end-1].End] {
			edits = append(edits, bodyEdit{start: heldTokens[item.end-1].End, end: heldTokens[item.alias].End})
		}
	}
	return applyEdits(held, edits)
}

// selectExpression is one expression of a select list: the tokens from start to
// before end, and the alias written after AS, or -1.
type selectExpression struct{ start, end, alias int }

// selectExpressions answers every expression of every select list, in the order
// they start.
func selectExpressions(tokens []lexer.Token) []selectExpression {
	var items []selectExpression
	for i, starts := range selectItemStarts(tokens) {
		if !starts || isWord(tokens, i, "distinct", "all") {
			continue
		}
		item := selectExpression{start: i, end: selectExpressionEnd(tokens, i), alias: -1}
		if isWord(tokens, item.end, "as") && item.end+1 < len(tokens) {
			item.alias = item.end + 1
		}
		items = append(items, item)
	}
	return items
}
