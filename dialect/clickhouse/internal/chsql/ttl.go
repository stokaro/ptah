package chsql

import (
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/precedence"
)

// SameTTL compares the TTL rules of a table. Two rule lists that compare the
// same by tokens ([SameExpression]) are the same. So are two whose rules read
// alike one by one: each rule's expression and its WHERE condition as the
// operations they group under ClickHouse's precedence ([precedence.Canonical]),
// with DELETE, the action a rule takes when it names none, read as no action.
//
// That reading is how the server stores a rule. Measured on 24.10 and 26.11,
// `d + INTERVAL 1 SECOND + INTERVAL 30 MINUTE DELETE` reads back as
// `(d + toIntervalSecond(1)) + toIntervalMinute(30)`, and the two lines differ
// on a redundant parenthesis: 26.11 keeps `(d + toIntervalDay(1))` and 24.10
// drops it. Compared by tokens alone, every apply would plan MODIFY TTL again.
//
// A rule with another action, such as RECOMPRESS, TO DISK, TO VOLUME or GROUP
// BY, or an expression the precedence does not read, leaves the two lists to
// the token comparison.
func SameTTL(a, b string) bool {
	if SameExpression(a, b) {
		return true
	}
	readA, okA := ttlKey(a)
	readB, okB := ttlKey(b)
	return okA && okB && readA == readB
}

// ttlKey returns the rules of ttl as one comparison key, and false where ttl
// holds no rule or a rule [ttlRuleKey] does not read.
func ttlKey(ttl string) (string, bool) {
	items := splitList(ttl, significant(ttl))
	if len(items) == 0 {
		return "", false
	}
	keys := make([]string, 0, len(items))
	for _, item := range items {
		key, ok := ttlRuleKey(item.text)
		if !ok {
			return "", false
		}
		keys = append(keys, key)
	}
	return strings.Join(keys, ", "), true
}

// ttlRuleKey reads one TTL rule, `expression [DELETE] [WHERE condition]`, as
// its expression and its condition under ClickHouse's precedence. It returns
// false where the rule has anything else after its expression, or a part the
// precedence does not read.
func ttlRuleKey(rule string) (string, bool) {
	tokens := significant(rule)
	expression, rest := rule, []lexer.Token(nil)
	if at := ttlActionAt(tokens); at >= 0 {
		expression, rest = rule[:tokens[at].Start], tokens[at:]
	}
	if len(rest) > 0 && rest[0].MatchIdentifierValue("DELETE") {
		rest = rest[1:]
	}
	key, ok := ttlExpression(expression)
	switch {
	case !ok:
		return "", false
	case len(rest) == 0:
		return key, true
	case !rest[0].MatchIdentifierValue("WHERE"):
		return "", false
	}
	condition, ok := ttlExpression(rule[rest[0].End:])
	if !ok {
		return "", false
	}
	return key + " WHERE " + condition, true
}

// ttlActionAt returns the index of the first DELETE or WHERE in tokens outside
// parentheses and brackets, which ends a rule's expression, and -1 where there
// is none. The server prints a column named delete or where bare, measured on
// 24.10 and 26.11, so such a column ends the expression too, before the
// operator that needs it; the expression then does not read, and the rules
// compare by tokens.
func ttlActionAt(tokens []lexer.Token) int {
	depth := 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("(") || token.MatchOperatorValue("["):
			depth++
		case token.MatchOperatorValue(")") || token.MatchOperatorValue("]"):
			depth--
		case depth == 0 && (token.MatchIdentifierValue("DELETE") || token.MatchIdentifierValue("WHERE")):
			return i
		}
	}
	return -1
}

// ttlExpression returns expression as the operations it groups under
// ClickHouse's precedence, and false where it is empty or the precedence does
// not read it.
func ttlExpression(expression string) (string, bool) {
	return precedence.Canonical(expression, precedence.ClickHouseOperators, dialectlexer.Options(platform.ClickHouse))
}
