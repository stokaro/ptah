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
// alike one by one: each rule's expression as the operations it groups under
// ClickHouse's precedence ([precedence.Canonical]), and its action as the
// server stores it. DELETE, the action a rule takes when it names none, reads
// as no action, and its WHERE condition reads as an expression.
//
// That reading is how the server stores a rule. Measured on 24.10 and 26.11,
// `d + INTERVAL 1 SECOND + INTERVAL 30 MINUTE DELETE` reads back as
// `(d + toIntervalSecond(1)) + toIntervalMinute(30)`, and the two lines differ
// on a redundant parenthesis: 26.11 keeps `(d + toIntervalDay(1))` and 24.10
// drops it. Compared by tokens alone, every apply would plan MODIFY TTL again.
//
// The other actions read as [ttlActionKey] says. A rule with an action written
// any other way, or an expression the precedence does not read, leaves the two
// lists to the token comparison.
func SameTTL(a, b string) bool {
	if SameExpression(a, b) {
		return true
	}
	readA, okA := ttlKey(a)
	readB, okB := ttlKey(b)
	return okA && okB && readA == readB
}

// TTLKeepsRows reports whether every rule of ttl moves or recompresses the
// rows it reaches, with TO DISK, TO VOLUME or RECOMPRESS CODEC, so that the
// rules delete no row and merge none into another. A rule that names no
// action deletes its rows, as DELETE and WHERE do, and GROUP BY merges them
// into one. It returns false where ttl holds no rule or a rule whose action
// [ttlActionAt] does not find, so a rule read wrong counts as one that
// deletes.
func TTLKeepsRows(ttl string) bool {
	rules := ttlRules(ttl)
	if len(rules) == 0 {
		return false
	}
	for _, rule := range rules {
		tokens := significant(rule)
		at := ttlActionAt(tokens)
		if at < 0 || !tokens[at].MatchIdentifierValue("TO") && !tokens[at].MatchIdentifierValue("RECOMPRESS") {
			return false
		}
	}
	return true
}

// ttlKey returns the rules of ttl as one comparison key, and false where ttl
// holds no rule or a rule [ttlRuleKey] does not read.
func ttlKey(ttl string) (string, bool) {
	rules := ttlRules(ttl)
	if len(rules) == 0 {
		return "", false
	}
	keys := make([]string, 0, len(rules))
	for _, rule := range rules {
		key, ok := ttlRuleKey(rule)
		if !ok {
			return "", false
		}
		keys = append(keys, key)
	}
	return strings.Join(keys, ", "), true
}

// ttlRules splits ttl into the text of its rules. A comma outside parentheses
// and brackets ends a rule, except in the action of a GROUP BY rule, where the
// server reads a comma as part of a list: between keys it adds a key, and in
// SET it adds an assignment where a column and = follow it. Measured on 24.10
// and 26.11, `GROUP BY id, d + INTERVAL 2 MONTH DELETE` is refused, and
// `GROUP BY id SET x = max(x), d + INTERVAL 2 MONTH` holds two rules. An empty
// rule, as in `a,,b`, has empty text.
func ttlRules(ttl string) []string {
	tokens := significant(ttl)
	if len(tokens) == 0 {
		return nil
	}
	text := func(rule []lexer.Token) string {
		if len(rule) == 0 {
			return ""
		}
		return ttl[rule[0].Start:rule[len(rule)-1].End]
	}
	var rules []string
	start, depth := 0, 0
	keys, assignments := false, false
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("(") || token.MatchOperatorValue("["):
			depth++
		case token.MatchOperatorValue(")") || token.MatchOperatorValue("]"):
			depth--
		case depth != 0:
		case token.MatchIdentifierValue("GROUP") && i+1 < len(tokens) && tokens[i+1].MatchIdentifierValue("BY"):
			keys = true
		case keys && token.MatchIdentifierValue("SET"):
			keys, assignments = false, true
		case token.MatchOperatorValue(",") && !keys && (!assignments || !assignmentAt(tokens, i+1)):
			rules = append(rules, text(tokens[start:i]))
			start, assignments = i+1, false
		}
	}
	return append(rules, text(tokens[start:]))
}

// assignmentAt reports whether tokens hold, from index i, a column and the =
// that make an assignment of SET.
func assignmentAt(tokens []lexer.Token, i int) bool {
	if i+1 >= len(tokens) || !tokens[i+1].MatchOperatorValue("=") {
		return false
	}
	return tokens[i].Type == lexer.TokenIdentifier || tokens[i].Type == lexer.TokenString && strings.HasPrefix(tokens[i].Value, `"`)
}

// ttlRuleKey reads one TTL rule, an expression and the action after it, as
// the expression under ClickHouse's precedence and the action as
// [ttlActionKey] reads it. It returns false where a part does not read.
func ttlRuleKey(rule string) (string, bool) {
	tokens := significant(rule)
	at := ttlActionAt(tokens)
	if at < 0 {
		return ttlExpression(rule)
	}
	key, ok := ttlExpression(rule[:tokens[at].Start])
	if !ok {
		return "", false
	}
	action, ok := ttlActionKey(rule, tokens[at:])
	if !ok {
		return "", false
	}
	return key + action, true
}

// ttlActionAt returns the index of the token in tokens, outside parentheses
// and brackets, that starts a rule's action and so ends its expression: DELETE,
// WHERE, TO DISK, TO VOLUME, RECOMPRESS CODEC or GROUP BY. It returns -1 where
// there is none. The server prints a column named delete or where bare,
// measured on 24.10 and 26.11, so such a column ends the expression too, before
// the operator that needs it; the expression then does not read, and the rules
// compare by tokens.
func ttlActionAt(tokens []lexer.Token) int {
	return topLevelIndex(tokens, func(i int) bool {
		switch {
		case tokens[i].MatchIdentifierValue("DELETE"), tokens[i].MatchIdentifierValue("WHERE"):
			return true
		case i+1 == len(tokens):
			return false
		case tokens[i].MatchIdentifierValue("TO"):
			return tokens[i+1].MatchIdentifierValue("DISK") || tokens[i+1].MatchIdentifierValue("VOLUME")
		case tokens[i].MatchIdentifierValue("RECOMPRESS"):
			return tokens[i+1].MatchIdentifierValue("CODEC")
		default:
			return tokens[i].MatchIdentifierValue("GROUP") && tokens[i+1].MatchIdentifierValue("BY")
		}
	})
}

// topLevelIndex returns the index of the first token outside parentheses and
// brackets for whose index starts reports true, and -1 where there is none.
func topLevelIndex(tokens []lexer.Token, starts func(i int) bool) int {
	depth := 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("(") || token.MatchOperatorValue("["):
			depth++
		case token.MatchOperatorValue(")") || token.MatchOperatorValue("]"):
			depth--
		case depth == 0 && starts(i):
			return i
		}
	}
	return -1
}

// ttlActionKey reads the action of a rule, whose tokens action holds from the
// word that starts it, as the server stores it. Measured on 24.10, 26.3 and
// 26.11, the server writes each keyword in upper case, an INTERVAL in a
// GROUP BY or SET expression as its call, and the expressions with the
// grouping the precedence implies:
//
//   - DELETE reads as no action, and WHERE condition, with or without DELETE
//     before it, as the condition under ClickHouse's precedence;
//   - TO DISK 'name' and TO VOLUME 'name' read as the string, which the server
//     keeps as written and takes in single quotes only;
//   - RECOMPRESS CODEC(...) reads as the tokens of the codec, which the server
//     keeps as written: 24.10 refuses zstd where it takes ZSTD;
//   - GROUP BY reads each key as an expression, and each assignment of SET as
//     the column it names and its expression. 26.11 keeps GROUP BY (id) as
//     written where 24.10 and 26.3 store GROUP BY id, and 24.10 refuses
//     GROUP BY (id, d), a tuple, where 26.11 takes it; a key that is a tuple
//     reads as one, not as the keys it holds.
//
// It returns false where the action is written any other way.
func ttlActionKey(rule string, action []lexer.Token) (string, bool) {
	switch {
	case action[0].MatchIdentifierValue("DELETE") && len(action) == 1:
		return "", true
	case action[0].MatchIdentifierValue("DELETE"):
		action = action[1:]
		if !action[0].MatchIdentifierValue("WHERE") {
			return "", false
		}
		return ttlCondition(rule, action)
	case action[0].MatchIdentifierValue("WHERE"):
		return ttlCondition(rule, action)
	case action[0].MatchIdentifierValue("TO"):
		return ttlDestination(action)
	case action[0].MatchIdentifierValue("RECOMPRESS"):
		return " RECOMPRESS CODEC " + strings.Join(expressionTokens(rule[action[1].End:]), " "), len(action) > 2
	default:
		return ttlGrouping(rule, action[2:])
	}
}

// ttlCondition reads WHERE condition, whose tokens action holds from WHERE.
func ttlCondition(rule string, action []lexer.Token) (string, bool) {
	condition, ok := ttlExpression(rule[action[0].End:])
	return " WHERE " + condition, ok
}

// ttlDestination reads TO DISK 'name' or TO VOLUME 'name', whose tokens
// action holds from TO. The name reads as the precedence reads a literal, so
// a name the server refuses, such as one in double quotes, keeps a key no
// stored rule has.
func ttlDestination(action []lexer.Token) (string, bool) {
	if len(action) != 3 {
		return "", false
	}
	name, ok := ttlExpression(action[2].Value)
	return " TO " + strings.ToUpper(action[1].Value) + " " + name, ok
}

// ttlGrouping reads the keys and the SET assignments of GROUP BY, whose
// tokens after BY grouping holds.
func ttlGrouping(rule string, grouping []lexer.Token) (string, bool) {
	at := topLevelIndex(grouping, func(i int) bool { return grouping[i].MatchIdentifierValue("SET") })
	if at < 0 {
		keys, ok := ttlExpressions(rule, grouping, ttlExpression)
		return " GROUP BY " + keys, ok
	}
	keys, okKeys := ttlExpressions(rule, grouping[:at], ttlExpression)
	set, okSet := ttlExpressions(rule, grouping[at+1:], ttlAssignment)
	return " GROUP BY " + keys + " SET " + set, okKeys && okSet
}

// ttlExpressions reads each item of the comma-separated list tokens holds, a
// part of rule, with read, and joins what it reads. It returns false where the
// list is empty or an item does not read.
func ttlExpressions(rule string, tokens []lexer.Token, read func(string) (string, bool)) (string, bool) {
	items := splitList(rule, tokens)
	if len(items) == 0 {
		return "", false
	}
	keys := make([]string, 0, len(items))
	for _, item := range items {
		key, ok := read(item.text)
		if !ok {
			return "", false
		}
		keys = append(keys, key)
	}
	return strings.Join(keys, ", "), true
}

// ttlAssignment reads one assignment of SET, column = expression, as the
// column and the expression under ClickHouse's precedence. The expression is
// read alone, so that x = (a OR b) and x = a OR b, which the server stores
// alike, give one key.
func ttlAssignment(assignment string) (string, bool) {
	tokens := significant(assignment)
	if len(tokens) < 3 || !tokens[1].MatchOperatorValue("=") {
		return "", false
	}
	column, okColumn := ttlExpression(assignment[:tokens[1].Start])
	value, okValue := ttlExpression(assignment[tokens[1].End:])
	return column + " = " + value, okColumn && okValue
}

// ttlExpression returns expression as the operations it groups under
// ClickHouse's precedence, and false where it is empty or the precedence does
// not read it.
func ttlExpression(expression string) (string, bool) {
	return precedence.Canonical(expression, precedence.ClickHouseOperators, dialectlexer.Options(platform.ClickHouse))
}
