// Package chsql shares ClickHouse storage expression comparisons and the rules
// of in-place storage changes between the owning comparator, planner, renderer
// and reversal. It does not assert general SQL equivalence; only token spacing,
// outer key-list grouping, the order of table settings, the operations of a
// key element and of a TTL rule as ClickHouse's precedence reads them
// ([precedence.Canonical]), the action keywords of TTL rules, and the Keeper
// path and replica name a Replicated engine leaves to the server's defaults
// ([SameEngine]) are normalized.
package chsql

import (
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
)

// SameTable compares current storage a with declared storage b, clause by
// clause: the engine by [SameEngine], keys without their outer grouping,
// settings as a set of entries in which index_granularity that only a names
// does not count, TTL rules by [SameTTL], and everything else by tokens. Two
// observations compare the same way.
func SameTable(a, b *chschema.ObservedTable) bool { return len(Changed(a, b)) == 0 }

// SameIndex compares type tokens and the exact unsigned granularity. Type
// parameters retain their token boundaries, quoted values, and order.
func SameIndex(a, b *chschema.ObservedIndex) bool {
	return a.Granularity == b.Granularity && SameExpression(a.IndexType, b.IndexType)
}

// Preserve token boundaries, quoted text, identifier case, and order. Removing
// whitespace from the whole expression would equate different string literals.
// A quoted name compares by the name it spells ([chcolumn.ComparableIdentifier]),
// since the server prints a name back in its own spelling: a sorting key
// written (`id`) reads back as id. A double-quoted name is one too, which the
// lexer reads as a string; a string literal is single-quoted.
func expressionTokens(expression string) []string {
	lex := lexer.NewLexerWithOptions(expression, dialectlexer.Options(platform.ClickHouse))
	var tokens []string
	for {
		token := lex.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return tokens
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		case lexer.TokenIdentifier, lexer.TokenString:
			tokens = append(tokens, chcolumn.ComparableIdentifier(token.Value))
		default:
			tokens = append(tokens, token.Value)
		}
	}
}

// SameExpression compares tokens while preserving literals, case, and order.
func SameExpression(a, b string) bool { return slices.Equal(expressionTokens(a), expressionTokens(b)) }

// SameKey also accepts catalog key lists without their outer tuple grouping,
// written as parentheses or as a call of tuple, which is how the server stores
// a key that gives a direction: `(id DESC, name)` as `tuple(id DESC, name)`. It
// compares the expressions of two lists that differ in tokens as
// [precedence.Canonical] reads them, so a key written with CASE, ::, CAST AS
// or IS NOT DISTINCT FROM equals the spelling ClickHouse stores for it.
//
// A name written with dots compares as one name ([joinedNames]). Measured on
// 26.12, the server refuses a key that holds `n.v` in backticks, n.v without
// them and n.v with each part in backticks as duplicate expressions.
func SameKey(a, b string) bool {
	a, b = joinedNames(a), joinedNames(b)
	if slices.Equal(keyTokens(a), keyTokens(b)) {
		return true
	}
	left, right := keyItems(a), keyItems(b)
	return len(left) == len(right) && slices.EqualFunc(left, right, listItem.same)
}

// joinedNames returns expression with each name written with dots, such as n.v,
// quoted as the one name it spells. A tuple element written by its position,
// t.1, stays apart: it is a call of tupleElement, not a name.
func joinedNames(expression string) string {
	tokens := significant(expression)
	var text strings.Builder
	written := 0
	for i := 0; i < len(tokens); i++ {
		name, last := dottedName(tokens, i)
		if last == i {
			continue
		}
		text.WriteString(expression[written:tokens[i].Start])
		text.WriteString(sqlident.Quote(platform.ClickHouse, name))
		written, i = tokens[last].End, last
	}
	text.WriteString(expression[written:])
	return text.String()
}

// dottedName returns the name that starts at tokens[i], its parts joined by
// dots, and the index of its last token, which is i for anything but a name of
// more than one part.
func dottedName(tokens []lexer.Token, i int) (name string, last int) {
	part, named := namePart(tokens[i])
	if !named {
		return "", i
	}
	name, last = part, i
	for last+2 < len(tokens) && tokens[last+1].MatchOperatorValue(".") {
		part, named = namePart(tokens[last+2])
		if !named {
			break
		}
		name += "." + part
		last += 2
	}
	return name, last
}

// namePart returns the name an identifier token spells. The lexer reads the 1 of
// t.1 as an identifier, and a double-quoted name as a string.
func namePart(token lexer.Token) (string, bool) {
	quoted := strings.HasPrefix(token.Value, "`") || strings.HasPrefix(token.Value, `"`)
	if !quoted && (token.Type != lexer.TokenIdentifier || token.Value[0] >= '0' && token.Value[0] <= '9') {
		return "", false
	}
	return chcolumn.UnquoteIdentifier(token.Value)
}

func keyTokens(expression string) []string {
	tokens := expressionTokens(expression)
	// system.tables may omit the outer tuple parentheses on a key list. Strip
	// only a balanced pair enclosing the entire expression, never inner groups.
	for grouping := keyGrouping(tokens); grouping > 0; grouping = keyGrouping(tokens) {
		tokens = tokens[grouping : len(tokens)-1]
	}
	return tokens
}

// keyGrouping returns how many tokens open the group that holds the whole key:
// one for a parenthesis, two for a call of tuple, and none for a key that is
// not one group.
func keyGrouping(tokens []string) int {
	switch {
	case enclosesKey(tokens):
		return 1
	case len(tokens) > 0 && strings.EqualFold(tokens[0], "tuple") && enclosesKey(tokens[1:]):
		return 2
	default:
		return 0
	}
}

func enclosesKey(tokens []string) bool {
	if len(tokens) < 2 || tokens[0] != "(" || tokens[len(tokens)-1] != ")" {
		return false
	}
	depth := 0
	for i, token := range tokens {
		switch token {
		case "(":
			depth++
		case ")":
			depth--
		}
		if depth == 0 {
			return i == len(tokens)-1
		}
	}
	return false
}
