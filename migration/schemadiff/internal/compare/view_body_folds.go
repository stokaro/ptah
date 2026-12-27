package compare

import (
	"regexp"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// stripSQLBodyComments blanks ordinary comments before any normalization can
// mistake their contents for SQL or erase the line break that ends a comment.
func stripSQLBodyComments(body, dialect string) string {
	scanner := lexer.NewLexerWithOptions(body, dialectlexer.Options(dialect))
	var edits []bodyEdit
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		if token.Type == lexer.TokenComment && !strings.HasPrefix(token.Value, "/*+") &&
			!strings.HasPrefix(token.Value, "/*!") && !strings.HasPrefix(token.Value, "/*M!") {
			edits = append(edits, bodyEdit{start: token.Start, end: token.End, text: " "})
		}
	}
	return applyEdits(body, edits)
}

// stripDefaultSelectAliases drops the alias of a complete select item only
// when it repeats the name the server gives that item.
func stripDefaultSelectAliases(body, dialect string) string {
	tokens := viewTokens(body, dialect)
	comparison := comparisonOf(dialect)
	var edits []bodyEdit
	for start, item := range selectItemStarts(tokens) {
		if !item || !isName(tokens, start) {
			continue
		}
		end := defaultSelectAlias(tokens, start, comparison)
		if end < 0 || !isWord(tokens, end+1, "as") || !isName(tokens, end+2) || !endsAlias(tokens, end+3) {
			continue
		}
		name := tokens[end].Value
		if end > start && isOperator(tokens, end, ")") {
			name = tokens[start].Value
		}
		if name == tokens[end+2].Value {
			edits = append(edits, bodyEdit{start: tokens[end].End, end: tokens[end+2].End})
		}
	}
	return applyEdits(body, edits)
}

func defaultSelectAlias(tokens []lexer.Token, start int, comparison descriptor.Comparison) int {
	if isOperator(tokens, start+1, "(") {
		if comparison.ViewAggregateDefaultAlias && isWord(tokens, start, "count", "sum", "avg", "min", "max") {
			return matchingParenthesis(tokens, start+1)
		}
		return -1
	}
	end := start
	for isOperator(tokens, end+1, ".") && isName(tokens, end+2) {
		end += 2
	}
	return end
}

func endsAlias(tokens []lexer.Token, i int) bool {
	return i == len(tokens) || tokens[i].Type == lexer.TokenSemicolon || isOperator(tokens, i, ",") ||
		isOperator(tokens, i, ")") || isWord(tokens, i, "from", "union", "except", "intersect", "into", "for")
}

var simpleViewComparison = regexp.MustCompile(
	`^\([a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)*\s*(?:=|<>|!=|<=|>=|<|>|like|is(?:\s+not)?)\s*` +
		`(?:[a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)*|[0-9]+(?:\.[0-9]+)?|'[^']*'|true|false|null)\)$`,
)

// stripSimpleComparisonParentheses only folds a complete Boolean operand.
// A comparison can also be the input of an operator or a cast, whose
// grouping is part of the expression being compared.
func stripSimpleComparisonParentheses(body, dialect string) string {
	tokens := viewTokens(body, dialect)
	contexts := aliasContexts(tokens)
	var edits []bodyEdit
	for i, token := range tokens {
		if !isOperator(tokens, i, "(") {
			continue
		}
		closing := matchingParenthesis(tokens, i)
		if closing <= i || !simpleViewComparison.MatchString(body[token.Start:tokens[closing].End]) {
			continue
		}
		if startsBooleanOperand(tokens, i, closing) || wholeOrderItem(tokens, contexts, i, closing) {
			edits = takeEdits(edits, parenthesesEdits(body, token, tokens[closing]))
			continue
		}
		edits = takeEdits(edits, conditionWithoutGroup(body, tokens, i))
	}
	return applyEdits(body, edits)
}

// startsBooleanOperand recognizes the first conjunct or disjunct just inside
// an enclosing group, as in ((a > 1) OR b > 1).
func startsBooleanOperand(tokens []lexer.Token, opening, closing int) bool {
	return isOperator(tokens, opening-1, "(") &&
		(isWord(tokens, closing+1, "or") || isWord(tokens, closing+1, "and") && logicalAnd(tokens, closing+1))
}

func wholeOrderItem(tokens []lexer.Token, contexts []aliasContext, opening, closing int) bool {
	before := opening - 1
	return before >= 0 && (contexts[before] == aliasOrder || contexts[before] == aliasWindowOrder) &&
		(isWord(tokens, before, "by") || isOperator(tokens, before, ",")) && orderItemEnd(tokens, opening) == closing+1
}
