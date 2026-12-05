package compare

import (
	"slices"
	"strings"

	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// foldViewJoins reads the joins of a normalized view body in the one spelling
// a server that rewrites them stores, where dialect's descriptor states
// [descriptor.Comparison.ViewJoinsParenthesized]; any other dialect gets body
// unchanged.
//
// MySQL 26.10 stores `SELECT t.id FROM t INNER JOIN u AS a ON a.id = t.id`
// as select `t`.`id` AS `id` from (`t` join `u` `a` on((`a`.`id` = `t`.`id`))),
// and MariaDB 12.3 writes on(...) with one pair of parentheses. The fold is
// applied to the declared and the stored body alike, and each step keeps the
// query the body asks:
//
//   - INNER and CROSS are left out of a join, and OUTER out of LEFT and RIGHT
//     OUTER JOIN;
//   - AS is left out between a relation and its alias;
//   - the parentheses around a whole ON condition are left out, so `on((c))`,
//     `on(c)` and `on c` read alike, while `ON (a OR b) AND c` keeps its group;
//   - the parentheses a FROM clause starts with are left out where they hold a
//     join, since joins group from the left: `from ((t join u on c) join w on
//     d)` is `from t join u on c join w on d`. A join nested on the right, `t
//     join (u join w on c) on d`, keeps its parentheses, and so does a
//     subquery;
//   - a comma between the relations of a FROM clause is a join, which binds
//     looser than JOIN: `FROM t, u JOIN w ON c` is from t join (u join w on c),
//     as the server stores it;
//   - `l RIGHT JOIN r ON c` is r left join l on c, where l is everything the
//     right join takes on its left, in parentheses where it holds a join:
//     `t JOIN u ON c RIGHT JOIN w ON d` is w left join (t join u on c) on d;
//   - `l JOIN r USING (a, b)` is l join r on l.a = r.a and l.b = r.b, each
//     column named by the alias of its relation, or by the relation's name
//     where it has none, and a column the list repeats written once.
//
// Without the fold a declared join never reads as the stored one, and every
// plan replaces a view nobody changed (stokaro/ptah#6757). A USING list is
// read only where the left side is one relation: after a join, the column is
// that of whichever relation on the left holds it, which a view body does not
// say. A RIGHT JOIN with a USING list reads as MariaDB stores it, t.a = u.a
// in the order the declaration names the relations; MySQL writes u.a = t.a.
// Such a declaration still compares as another body on MySQL
// (stokaro/ptah#7042).
func foldViewJoins(body, dialect string) string {
	if !comparisonOf(dialect).ViewJoinsParenthesized {
		return body
	}
	for range len(body) {
		folded, changed := foldOneJoin(body, viewTokens(body, dialect))
		if !changed {
			break
		}
		body = folded
	}
	return body
}

// viewTokens is body's tokens without white space and comments, read as
// dialect's lexer reads them.
func viewTokens(body, dialect string) []lexer.Token {
	var tokens []lexer.Token
	l := lexer.NewLexerWithOptions(body, dialectlexer.Options(dialect))
	for token := l.NextToken(); token.Type != lexer.TokenEOF; token = l.NextToken() {
		switch token.Type {
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		}
		tokens = append(tokens, token)
	}
	return tokens
}

// joinFolds are the steps of [foldViewJoins], in the order [foldOneJoin]
// tries them on a token. Each answers body with the step applied at the token
// at index, and whether it applied there.
var joinFolds = []func(body string, tokens []lexer.Token, index int) (string, bool){
	withoutJoinWord,
	withoutAliasAs,
	conditionWithoutParentheses,
	fromWithoutParentheses,
	commaAsJoin,
	rightJoinAsLeft,
	usingAsOn,
}

// foldOneJoin applies the first step of [foldViewJoins] that reaches a token
// of body, and reports whether one did.
func foldOneJoin(body string, tokens []lexer.Token) (string, bool) {
	for i := range tokens {
		for _, fold := range joinFolds {
			if folded, ok := fold(body, tokens, i); ok {
				return folded, true
			}
		}
	}
	return body, false
}

// withoutJoinWord is body without the INNER or CROSS at index before JOIN, or
// the OUTER between LEFT or RIGHT and JOIN.
func withoutJoinWord(body string, tokens []lexer.Token, index int) (string, bool) {
	inner := isWord(tokens, index, "inner", "cross")
	outer := isWord(tokens, index, "outer") && isWord(tokens, index-1, "left", "right")
	if !inner && !outer || !isWord(tokens, index+1, "join") {
		return body, false
	}
	return body[:tokens[index].Start] + body[tokens[index+1].Start:], true
}

// withoutAliasAs is body without the AS at index between a relation and its
// alias.
func withoutAliasAs(body string, tokens []lexer.Token, index int) (string, bool) {
	if !isWord(tokens, index, "as") || !relationAlias(tokens, index) {
		return body, false
	}
	return body[:tokens[index].Start] + body[tokens[index+1].Start:], true
}

// conditionWithoutParentheses is body without the parentheses after the ON at
// index where they hold the whole condition. Where they hold a part of it and
// touch the ON, it is body with a space between them, as `ON (a OR b) AND c`
// spells it.
func conditionWithoutParentheses(body string, tokens []lexer.Token, index int) (string, bool) {
	if !isWord(tokens, index, "on") || !isOperator(tokens, index+1, "(") {
		return body, false
	}
	closing := matchingParenthesis(tokens, index+1)
	switch {
	case closing < 0:
		return body, false
	case endsCondition(tokens, closing+1):
		return withoutParentheses(body, tokens[index+1], tokens[closing]), true
	case tokens[index+1].Start == tokens[index].End:
		return body[:tokens[index].End] + " " + body[tokens[index].End:], true
	}
	return body, false
}

// fromWithoutParentheses is body without the parentheses the FROM clause at
// index starts with, where they hold a join. A subquery keeps them.
func fromWithoutParentheses(body string, tokens []lexer.Token, index int) (string, bool) {
	if !isWord(tokens, index, "from") || !isOperator(tokens, index+1, "(") || isWord(tokens, index+2, "select", "with", "values", "table") {
		return body, false
	}
	closing := matchingParenthesis(tokens, index+1)
	if closing < 0 || !holdsJoin(tokens, index+1, closing) {
		return body, false
	}
	return withoutParentheses(body, tokens[index+1], tokens[closing]), true
}

// joinsRelations reports whether the comma at index separates two relations
// of a FROM clause: the first word before it at its own level is FROM, with
// no other clause between them.
func joinsRelations(tokens []lexer.Token, index int) bool {
	start := operandStart(tokens, index)
	return start > 0 && isWord(tokens, start-1, "from")
}

// operandStart is the index of the first token of the join operand that ends
// before index: the token after the FROM, the parenthesis or the comma that
// opens it at index's level. It is -1 where a word that starts another clause
// comes first.
func operandStart(tokens []lexer.Token, index int) int {
	depth := 0
	for i := index - 1; i >= 0; i-- {
		switch {
		case isOperator(tokens, i, ")"):
			depth++
		case isOperator(tokens, i, "("):
			if depth == 0 {
				return i + 1
			}
			depth--
		case depth > 0:
		case isOperator(tokens, i, ","), isWord(tokens, i, "from"):
			return i + 1
		case isWord(tokens, i, "select", "where", "group", "by", "having", "order", "limit", "window", "into", "values", "set", "union", "except", "intersect"):
			return -1
		}
	}
	return -1
}

// operandEnd is the index after the join operand that begins at index: the
// next comma at its level, a word that starts another clause, a parenthesis
// that closes its level, or the end of the body.
func operandEnd(tokens []lexer.Token, index int) int {
	depth := 0
	for i := index; i < len(tokens); i++ {
		switch {
		case isOperator(tokens, i, "("):
			depth++
		case isOperator(tokens, i, ")"):
			if depth == 0 {
				return i
			}
			depth--
		case depth > 0:
		case isOperator(tokens, i, ","), tokens[i].Type == lexer.TokenSemicolon,
			isWord(tokens, i, "where", "group", "having", "order", "limit", "union", "except", "intersect", "window", "for", "lock", "into"):
			return i
		}
	}
	return len(tokens)
}

// commaAsJoin is body with the comma at index written as a join, where it
// separates two relations of a FROM clause, and the relations after it up to
// the next comma in parentheses where they hold a join: a comma binds looser
// than JOIN.
func commaAsJoin(body string, tokens []lexer.Token, index int) (string, bool) {
	if !isOperator(tokens, index, ",") || !joinsRelations(tokens, index) {
		return body, false
	}
	end := operandEnd(tokens, index+1)
	if end <= index+1 || !holdsJoin(tokens, index, end) {
		return body[:tokens[index].Start] + " join " + body[tokens[index].End:], true
	}
	return body[:tokens[index].Start] + " join (" + body[tokens[index+1].Start:tokens[end-1].End] + ")" + body[tokens[end-1].End:], true
}

// rightJoinAsLeft is body with the RIGHT JOIN at index written as the LEFT
// JOIN the server stores, and reports whether the join was read: a right side
// of one relation, aliased or not, followed by an ON condition. A NATURAL
// RIGHT JOIN is not read.
func rightJoinAsLeft(body string, tokens []lexer.Token, index int) (string, bool) {
	if !isWord(tokens, index, "right") || !isWord(tokens, index+1, "join") || isWord(tokens, index-1, "natural") {
		return body, false
	}
	start := operandStart(tokens, index)
	right, _, ok := relation(body, tokens, index+2)
	if start < 0 || start >= index || !ok || !isWord(tokens, right, "on") {
		return body, false
	}
	conditionEnd := right + 1
	for depth := 0; conditionEnd < len(tokens) && (depth > 0 || !endsCondition(tokens, conditionEnd)); conditionEnd++ {
		switch {
		case isOperator(tokens, conditionEnd, "("):
			depth++
		case isOperator(tokens, conditionEnd, ")"):
			depth--
		}
	}
	left := body[tokens[start].Start:tokens[index-1].End]
	if holdsJoin(tokens, start-1, index) {
		left = "(" + left + ")"
	}
	return body[:tokens[start].Start] + body[tokens[index+2].Start:tokens[right-1].End] + " left join " + left + " " +
		body[tokens[right].Start:tokens[conditionEnd-1].End] + body[tokens[conditionEnd-1].End:], true
}

// usingAsOn is body with the USING list at index written as the ON condition
// the server stores, and reports whether the list was read: each side of the
// join is one relation. A right join's list is read as a left join's, and
// the right join is then read as [foldViewJoins] says.
func usingAsOn(body string, tokens []lexer.Token, index int) (string, bool) {
	if !isWord(tokens, index, "using") || !isOperator(tokens, index+1, "(") {
		return body, false
	}
	closing := matchingParenthesis(tokens, index+1)
	join, keyword := usingJoin(tokens, index)
	if closing < 0 || join < 0 || isWord(tokens, keyword-1, "natural") {
		return body, false
	}
	start := operandStart(tokens, keyword)
	if start < 0 {
		return body, false
	}
	leftEnd, leftName, leftOK := relation(body, tokens, start)
	rightEnd, rightName, rightOK := relation(body, tokens, join+1)
	if !leftOK || !rightOK || leftName == "" || rightName == "" || leftEnd != keyword || rightEnd != index {
		return body, false
	}
	conditions := usingConditions(body, tokens[index+2:closing], leftName, rightName)
	if len(conditions) == 0 {
		return body, false
	}
	return body[:tokens[index].Start] + "on " + strings.Join(conditions, " and ") + body[tokens[closing].End:], true
}

// usingJoin answers the index of the JOIN the USING list at index belongs to,
// or -1 where none does, and the index of the word its join keyword starts
// with: the LEFT or RIGHT before it, or the JOIN itself.
func usingJoin(tokens []lexer.Token, index int) (join, keyword int) {
	join = index - 1
	for depth := 0; join >= 0 && (depth > 0 || !isWord(tokens, join, "join")); join-- {
		switch {
		case isOperator(tokens, join, ")"):
			depth++
		case isOperator(tokens, join, "("):
			depth--
		}
	}
	keyword = join
	if isWord(tokens, join-1, "left", "right") {
		keyword = join - 1
	}
	return join, keyword
}

// usingConditions writes each column of a USING list as the equality of the
// column of left and the column of right, a column the list repeats written
// once, compared in either case.
func usingConditions(body string, list []lexer.Token, left, right string) []string {
	var conditions []string
	seen := make(map[string]bool)
	for _, token := range list {
		column := body[token.Start:token.End]
		if token.MatchOperatorValue(",") || seen[strings.ToLower(column)] {
			continue
		}
		seen[strings.ToLower(column)] = true
		conditions = append(conditions, left+"."+column+" = "+right+"."+column)
	}
	return conditions
}

// relation reads the relation of body that begins at index, a name that may
// be qualified or a group in parentheses, and the alias after it, with or
// without AS. It answers the index after it and the name a column of it is
// qualified with, as body spells it: the alias, or the name of a relation that
// has none. A group without an alias reads, and has no such name.
func relation(body string, tokens []lexer.Token, index int) (end int, qualifier string, ok bool) {
	switch {
	case isOperator(tokens, index, "("):
		end = matchingParenthesis(tokens, index) + 1
		if end == 0 {
			return 0, "", false
		}
	case isName(tokens, index):
		end = index + 1
		for isOperator(tokens, end, ".") && isName(tokens, end+1) {
			end += 2
		}
		qualifier = body[tokens[index].Start:tokens[end-1].End]
	default:
		return 0, "", false
	}
	alias := end
	if isWord(tokens, alias, "as") {
		alias++
	}
	if isName(tokens, alias) && !isWord(tokens, alias, "natural", "straight_join", "group", "order", "having", "limit",
		"union", "except", "intersect", "window", "for", "lock", "into", "use", "force", "ignore", "partition", "lateral") {
		return alias + 1, body[tokens[alias].Start:tokens[alias].End], true
	}
	if alias != end {
		return 0, "", false
	}
	return end, qualifier, true
}

// relationAlias reports whether the AS at index stands between a relation
// named right after FROM, JOIN or a parenthesis that opens a join, and its
// alias.
func relationAlias(tokens []lexer.Token, index int) bool {
	if !isName(tokens, index+1) {
		return false
	}
	start := index - 1
	if !isName(tokens, start) {
		return false
	}
	for isOperator(tokens, start-1, ".") && isName(tokens, start-2) {
		start -= 2
	}
	return isWord(tokens, start-1, "from", "join") || isOperator(tokens, start-1, "(") && isWord(tokens, start-2, "from", "join")
}

// endsCondition reports whether the token at index ends an ON condition: the
// end of the body, a parenthesis that closes, a comma, or a word that starts
// another join or another clause.
func endsCondition(tokens []lexer.Token, index int) bool {
	return index >= len(tokens) || isOperator(tokens, index, ")") || isOperator(tokens, index, ",") ||
		tokens[index].Type == lexer.TokenSemicolon ||
		isWord(tokens, index, "join", "left", "right", "inner", "cross", "natural", "straight_join",
			"where", "group", "order", "having", "limit", "union", "except", "intersect", "window", "for", "lock", "into")
}

// holdsJoin reports whether the parentheses at open and closing hold a join
// at their own level, rather than inside a group they hold.
func holdsJoin(tokens []lexer.Token, open, closing int) bool {
	depth := 0
	for i := open + 1; i < closing; i++ {
		switch {
		case isOperator(tokens, i, "("):
			depth++
		case isOperator(tokens, i, ")"):
			depth--
		case depth == 0 && isWord(tokens, i, "join", "straight_join"):
			return true
		}
	}
	return false
}

// matchingParenthesis is the index of the parenthesis that closes the one at
// open, or -1 where none does.
func matchingParenthesis(tokens []lexer.Token, open int) int {
	depth := 0
	for i := open; i < len(tokens); i++ {
		switch {
		case isOperator(tokens, i, "("):
			depth++
		case isOperator(tokens, i, ")"):
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// withoutParentheses is body without the parentheses open and closing, each
// replaced by a space where it stood between two words and left out
// otherwise.
func withoutParentheses(body string, open, closing lexer.Token) string {
	body = withoutToken(body, closing)
	return withoutToken(body, open)
}

// withoutToken is body without token, which a space replaces where the text
// on both sides of it would otherwise join into one word.
func withoutToken(body string, token lexer.Token) string {
	separator := ""
	if token.Start > 0 && token.End < len(body) && isWordByte(body[token.Start-1]) && isWordByte(body[token.End]) {
		separator = " "
	}
	return body[:token.Start] + separator + body[token.End:]
}

// isWordByte reports whether b can end or start a word, a quoted name or a
// string.
func isWordByte(b byte) bool {
	return b == '_' || b == '`' || b == '"' || b == '\'' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= 0x80
}

// isWord reports whether the token at index is an unquoted word among words,
// compared in either case.
func isWord(tokens []lexer.Token, index int, words ...string) bool {
	if index < 0 || index >= len(tokens) || tokens[index].Type != lexer.TokenIdentifier {
		return false
	}
	return slices.ContainsFunc(words, func(word string) bool { return strings.EqualFold(tokens[index].Value, word) })
}

// isName reports whether the token at index names something: a word or a
// quoted name.
func isName(tokens []lexer.Token, index int) bool {
	return index >= 0 && index < len(tokens) && tokens[index].Type == lexer.TokenIdentifier &&
		!isWord(tokens, index, "select", "from", "join", "on", "where", "as", "using", "left", "right", "inner", "cross")
}

// isOperator reports whether the token at index is the operator value.
func isOperator(tokens []lexer.Token, index int, value string) bool {
	return index >= 0 && index < len(tokens) && tokens[index].MatchOperatorValue(value)
}
