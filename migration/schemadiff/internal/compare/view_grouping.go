package compare

import (
	"slices"
	"strings"

	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/precedence"
)

// stripSimpleComparisonParentheses is body without the parentheses around each
// comparison of two plain operands, such as (a = 1), that stands alone as an
// operand of AND, OR, XOR or NOT, as a whole condition, or as a whole element
// of a list. There they group nothing, and a server that prints a stored view
// writes them.
//
// Beside any other operator they decide what is compared: (a = 1) * b is not
// a = 1 * b, and (a = 1)::integer is not a = 1::integer. Those stay; see
// [groupedExpressions] for the ones a dialect's operator precedence makes
// redundant. That does not read a subquery, so the parentheses of a comparison
// that is the first of a chain, as in (a = 1) = ALL (SELECT f FROM t), are left
// out here where the chain groups from left to right: MariaDB stores it as
// a = 1 = all (select ...).
func stripSimpleComparisonParentheses(body, dialect string) string {
	chained := precedence.ComparisonsShareLevel(comparisonOf(dialect).OperatorPrecedence)
	// Each pass takes off one level of nested parentheses.
	for range len(body) {
		tokens := viewTokens(body, dialect)
		var edits []bodyEdit
		for i := range tokens {
			if group := loneComparison(body, tokens, i, chained); len(group) > 0 {
				edits = takeEdits(edits, group)
			}
		}
		if len(edits) == 0 {
			break
		}
		body = applyEdits(body, edits)
	}
	return body
}

// loneComparison answers the edits that take off the parentheses at index where
// they hold a comparison of two plain operands and nothing but a boolean
// operator or a boundary stands on either side, or, where chained says that
// comparisons group from left to right, another comparison after them.
func loneComparison(body string, tokens []lexer.Token, index int, chained bool) []bodyEdit { //revive:disable-line:flag-parameter -- a fact of the dialect, not a mode of the caller
	if !isOperator(tokens, index, "(") {
		return nil
	}
	closing := matchingParenthesis(tokens, index)
	if closing < index+4 || !simpleComparisonPattern.MatchString(body[tokens[index].Start:tokens[closing].End]) || !opensOperand(tokens, index-1) {
		return nil
	}
	if chain := chained && continuesComparison(tokens, closing+1); !chain && !closesOperand(tokens, closing+1) {
		return nil
	}
	return parenthesesEdits(body, tokens[index], tokens[closing])
}

// continuesComparison reports whether a comparison or IS stands at index.
func continuesComparison(tokens []lexer.Token, index int) bool {
	return isWord(tokens, index, "is") || slices.ContainsFunc([]string{"=", "<>", "!=", "<", ">", "<=", ">=", "<=>"}, func(operator string) bool {
		return isOperator(tokens, index, operator)
	})
}

// opensOperand reports whether a whole boolean operand, condition or element of
// a list starts after the token at index.
func opensOperand(tokens []lexer.Token, index int) bool {
	if index < 0 || isOperator(tokens, index, "(") || isOperator(tokens, index, ",") || tokens[index].Type == lexer.TokenSemicolon {
		return true
	}
	if isWord(tokens, index, "and") {
		return logicalAnd(tokens, index)
	}
	return isWord(tokens, index, "or", "xor", "not", "where", "on", "having", "when", "then", "else", "case",
		"select", "distinct", "all", "by", "if", "elsif", "elseif", "while", "until", "return")
}

// closesOperand reports whether a whole boolean operand, condition or element of
// a list ends before the token at index.
func closesOperand(tokens []lexer.Token, index int) bool {
	if isWord(tokens, index, "and") {
		return logicalAnd(tokens, index)
	}
	return endsCondition(tokens, index) || isWord(tokens, index, "or", "xor", "as", "from", "then", "when", "else", "end",
		"asc", "desc", "loop", "do", "full", "offset", "fetch", "settings", "with")
}

// groupedExpressions is body with each expression of a select list, each
// condition and each table function written with the parentheses its dialect's operator precedence
// needs and no others, in one spelling ([precedence.Canonical]). Two bodies
// that group an expression differently stay different. An expression the
// precedence does not read is left as it stands.
//
// It is what tells a stored `((1 + a) = b)` and a declared `1 + a = b`, which
// ask the same, from `1 + (a = b)`, which does not. It reads the bodies of a
// dialect that states an operator precedence and whose server is not asked to
// spell the declared view ([dbexprprobe.ResolveViewBodies]): the server's own
// spelling settles the grouping where it is.
func groupedExpressions(body, dialect string) string {
	facts := comparisonOf(dialect)
	if facts.OperatorPrecedence == "" || facts.ExpressionProbes != "" {
		return body
	}
	scheme := facts.OperatorPrecedence
	lexing := dialectlexer.Options(dialect)
	tokens := viewTokens(body, dialect)
	starts := selectItemStarts(tokens)
	var edits []bodyEdit
	for i := range tokens {
		var end int
		switch {
		case starts[i]:
			end = selectExpressionEnd(tokens, i)
		case isWord(tokens, i-1, "where", "having", "on"):
			end = conditionEnd(tokens, i)
		case isWord(tokens, i-1, "from", "join") && tokens[i].Type == lexer.TokenIdentifier && isOperator(tokens, i+1, "("):
			// A table function, whose arguments are expressions.
			end = matchingParenthesis(tokens, i+1) + 1
		default:
			continue
		}
		if end <= i {
			continue
		}
		from, to := tokens[i].Start, tokens[end-1].End
		if grouped, read := precedence.Canonical(body[from:to], scheme, lexing); read {
			edits = takeEdits(edits, []bodyEdit{{start: from, end: to, text: grouped}})
		}
	}
	return applyEdits(body, edits)
}

// selectExpressionEnd is the index after the last token of the select-list
// expression that starts at index, without its alias written after AS.
func selectExpressionEnd(tokens []lexer.Token, index int) int {
	depth := 0
	for i := index; i < len(tokens); i++ {
		switch {
		case isOperator(tokens, i, "("):
			depth++
		case isOperator(tokens, i, ")") && depth > 0:
			depth--
		case depth > 0:
		case isWord(tokens, i, "as"), isOperator(tokens, i, ","), endsCondition(tokens, i), isWord(tokens, i, "from"):
			return i
		}
	}
	return len(tokens)
}

// conditionEnd is the index after the last token of the condition that starts
// at index.
func conditionEnd(tokens []lexer.Token, index int) int {
	depth := 0
	for i := index; i < len(tokens); i++ {
		switch {
		case isOperator(tokens, i, "("):
			depth++
		case isOperator(tokens, i, ")") && depth > 0:
			depth--
		case depth > 0:
		case isWord(tokens, i, "left", "right") && isOperator(tokens, i+1, "("):
			// The functions LEFT and RIGHT, not the joins.
		case endsCondition(tokens, i):
			return i
		}
	}
	return len(tokens)
}

// sameNormalizedBodies reports whether two normalized bodies are one text, or
// one text once their expressions are grouped by the dialect's precedence.
func sameNormalizedBodies(left, right, dialect string) bool {
	return left == right || strings.TrimSpace(groupedExpressions(left, dialect)) == strings.TrimSpace(groupedExpressions(right, dialect))
}
