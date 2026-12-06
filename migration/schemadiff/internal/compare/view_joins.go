package compare

import (
	"cmp"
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
//     d)` is `from t join u on c join w on d`. So are those a group on the
//     right of a join starts with: `t join ((u join w on c) join x on d)` is
//     t join (u join w on c join x on d). A join nested on the right, `t join
//     (u join w on c) on d`, keeps its parentheses, and so does a subquery;
//   - a comma between the relations of a FROM clause is a join, which binds
//     looser than JOIN: `FROM t, u JOIN w ON c` is from t join (u join w on c),
//     as the server stores it;
//   - `l RIGHT JOIN r ON c` is r left join l on c, where l is everything the
//     right join takes on its left, in parentheses where it holds a join:
//     `t JOIN u ON c RIGHT JOIN w ON d` is w left join (t join u on c) on d;
//   - `l JOIN r USING (a, b)` is l join r on l.a = r.a and l.b = r.b, each
//     column named by the alias of its relation, or by the relation's name
//     where it has none, and a column the list repeats written once. A column
//     of the list the query names without a relation is the column of l, or
//     of r in a RIGHT JOIN, and is written so wherever the query block reads
//     it: `SELECT id FROM t LEFT JOIN u USING (id) WHERE id IS NULL` is
//     select t.id from t left join u on t.id = u.id where t.id is null.
//     Where the select list names another expression after a column of the
//     list, a GROUP BY, HAVING or ORDER BY that reads the name may read the
//     alias instead, and the list is not read; see [aliasShadowsColumn];
//   - an equality of two columns a relation qualifies, in a join's ON
//     condition, is written with the lower column first, as it reads the
//     same either way round; see [equalityInOrder].
//
// Without the fold a declared join never reads as the stored one, and every
// plan replaces a view nobody changed (stokaro/ptah#6757). A USING list is
// read here only where the left side is one relation: after a join, the
// column is that of whichever relation on the left holds it, which a view
// body does not say. The comparison that knows the declared columns reads it
// ([qualifyViewColumns]).
//
// It answers the [joinedColumns] of the USING lists it folds too; nil where
// it folds none.
func foldViewJoins(body, dialect string) (string, joinedColumns) {
	if !comparisonOf(dialect).ViewJoinsParenthesized {
		return body, nil
	}
	var joined joinedColumns
	for range len(body) {
		folded, pairs, changed := foldOneJoin(body, viewTokens(body, dialect))
		if !changed {
			break
		}
		for _, pair := range pairs {
			if joined == nil {
				joined = make(joinedColumns)
			}
			joined[pair] = struct{}{}
		}
		body = folded
	}
	return body, joined
}

// joinedColumns are the columns of the USING lists [foldViewJoins] folds, each
// with the relations on both sides of its join, keyed as relation.column in
// lower case. The relation is the alias, or the last part of the name where
// the relation has none.
//
// Such a column is two columns, one of each relation, and the qualifier is
// what says which one a reference reads: under a LEFT JOIN, t.id is the
// column of every row and u.id is NULL where u has no row. A comparison that
// takes the qualifiers a server adds off both bodies must keep these, or
// `SELECT u.id` and `SELECT t.id` over the same join read as one query.
type joinedColumns map[string]struct{}

// keeps reports whether the qualifier name in front of column names one of
// the joined columns.
func (j joinedColumns) keeps(name, column string) bool {
	_, ok := j[strings.ToLower(name+"."+column)]
	return ok
}

// viewTokens is body's tokens without white space and comments, read as
// dialect's lexer reads them.
func viewTokens(body, dialect string) []lexer.Token {
	// A view body averages a token for every few bytes; sized so, the slice
	// is rarely grown, and a body is read in a pass for each fold.
	tokens := make([]lexer.Token, 0, len(body)/4+8)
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

// joinFolds are the steps of [foldViewJoins] other than [usingAsOn], in the
// order [foldOneJoin] tries them on a token, before usingAsOn. Each answers
// body with the step applied at the token at index, and whether it applied
// there.
var joinFolds = []func(body string, tokens []lexer.Token, index int) (string, bool){
	withoutJoinWord,
	withoutAliasAs,
	conditionWithoutParentheses,
	fromWithoutParentheses,
	commaAsJoin,
	rightJoinAsLeft,
	equalityInOrder,
}

// foldOneJoin applies the first step of [foldViewJoins] that reaches a token
// of body, and reports whether one did, with the [joinedColumns] keys of a
// USING list it folded.
func foldOneJoin(body string, tokens []lexer.Token) (string, []string, bool) {
	for i := range tokens {
		for _, fold := range joinFolds {
			if folded, ok := fold(body, tokens, i); ok {
				return folded, nil, true
			}
		}
		if folded, pairs, ok := usingAsOn(body, tokens, i); ok {
			return folded, pairs, true
		}
	}
	return body, nil, false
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
// index starts with, where they hold a join, and without those a group of
// joins in parentheses at index starts with, where the group is the right
// operand of a join: MySQL 26.10 and MariaDB 12.3 store `FROM t, u JOIN w ON
// c JOIN x ON d` as from t join ((u join w on c) join x on d). A subquery
// keeps them.
func fromWithoutParentheses(body string, tokens []lexer.Token, index int) (string, bool) {
	opens := isWord(tokens, index, "from") || isOperator(tokens, index, "(") && isWord(tokens, index-1, "join")
	if !opens || !isOperator(tokens, index+1, "(") || isWord(tokens, index+2, "select", "with", "values", "table") {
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
// the right join is then read as [foldViewJoins] says. Each column of the
// list the query block reads without a relation is qualified with the
// relation the server reads it from, the left one, or the right one in a
// RIGHT JOIN, as MySQL 26.10 and MariaDB 12.3 store it. It answers the
// [joinedColumns] keys of the list too.
func usingAsOn(body string, tokens []lexer.Token, index int) (string, []string, bool) {
	if !isWord(tokens, index, "using") || !isOperator(tokens, index+1, "(") {
		return body, nil, false
	}
	closing := matchingParenthesis(tokens, index+1)
	join, keyword := usingJoin(tokens, index)
	if closing < 0 || join < 0 || isWord(tokens, keyword-1, "natural") {
		return body, nil, false
	}
	start := operandStart(tokens, keyword)
	if start < 0 {
		return body, nil, false
	}
	leftEnd, leftName, leftOK := relation(body, tokens, start)
	rightEnd, rightName, rightOK := relation(body, tokens, join+1)
	if !leftOK || !rightOK || leftName == "" || rightName == "" || leftEnd != keyword || rightEnd != index {
		return body, nil, false
	}
	columns := usingColumns(body, tokens[index+2:closing])
	if len(columns) == 0 {
		return body, nil, false
	}
	resolved := leftName
	if isWord(tokens, keyword, "right") {
		resolved = rightName
	}
	edits, ok := columnReferences(body, tokens, index, columns, resolved)
	if !ok {
		return body, nil, false
	}
	edits = append(edits, bodyEdit{
		start: tokens[index].Start, end: tokens[closing].End, text: "on " + usingConditions(columns, leftName, rightName),
	})
	pairs := make([]string, 0, 2*len(columns))
	for _, column := range columns {
		pairs = append(pairs,
			strings.ToLower(lastNamePart(leftName)+"."+column), strings.ToLower(lastNamePart(rightName)+"."+column))
	}
	return applyEdits(body, edits), pairs, true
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

// usingColumns is each column of a USING list as body spells it, a column the
// list repeats written once, compared in either case.
func usingColumns(body string, list []lexer.Token) []string {
	var columns []string
	for _, token := range list {
		column := body[token.Start:token.End]
		if token.MatchOperatorValue(",") || slices.ContainsFunc(columns, func(seen string) bool { return strings.EqualFold(seen, column) }) {
			continue
		}
		columns = append(columns, column)
	}
	return columns
}

// usingConditions writes each column as the equality of the column of left
// and the column of right.
func usingConditions(columns []string, left, right string) string {
	conditions := make([]string, 0, len(columns))
	for _, column := range columns {
		conditions = append(conditions, left+"."+column+" = "+right+"."+column)
	}
	return strings.Join(conditions, " and ")
}

// columnReferences answers the edits that qualify with relation each name of
// columns the query block holding the USING list at index reads without a
// relation: in its select list, its conditions, its GROUP BY, HAVING and
// ORDER BY, and the functions it calls. A subquery is a block of its own and
// is left as it is, and so is the list of any USING. It reports false where a
// parenthesis is left open, as no server stores, and where
// [aliasShadowsColumn] says a name may read an alias.
func columnReferences(body string, tokens []lexer.Token, index int, columns []string, relation string) ([]bodyEdit, bool) {
	low, high := queryBlock(tokens, index)
	if low < 0 || aliasShadowsColumn(body, tokens, low, high, columns) {
		return nil, false
	}
	var edits []bodyEdit
	for i := low; i < high; i++ {
		switch {
		case isOperator(tokens, i, "(") && isWord(tokens, i+1, "select", "with", "values", "table"),
			isWord(tokens, i, "using") && isOperator(tokens, i+1, "("):
			closing := matchingParenthesis(tokens, i)
			if isWord(tokens, i, "using") {
				closing = matchingParenthesis(tokens, i+1)
			}
			if closing < 0 {
				return nil, false
			}
			i = closing
		case unqualifiedColumn(body, tokens, i, columns):
			edits = append(edits, bodyEdit{start: tokens[i].Start, end: tokens[i].Start, text: relation + "."})
		}
	}
	return edits, true
}

// queryBlock answers the tokens of the query block that holds the token at
// index, from low to before high: the subquery whose parentheses hold it, or
// the whole body, cut at a UNION, EXCEPT or INTERSECT of the block's own
// level. The parentheses of a group of joins or of a condition do not start a
// block. low is -1 where a parenthesis is left open.
func queryBlock(tokens []lexer.Token, index int) (low, high int) {
	low, high = 0, len(tokens)
	depth := 0
	for i := index - 1; i >= 0 && low == 0; i-- {
		switch {
		case isOperator(tokens, i, ")"):
			depth++
		case isOperator(tokens, i, "(") && depth > 0:
			depth--
		case isOperator(tokens, i, "(") && isWord(tokens, i+1, "select", "with", "values", "table"):
			low, high = i+1, matchingParenthesis(tokens, i)
		}
	}
	if high < 0 {
		return -1, -1
	}
	depth = 0
	for i := low; i < high; i++ {
		switch {
		case isOperator(tokens, i, "("):
			depth++
		case isOperator(tokens, i, ")"):
			depth--
		case depth == 0 && isWord(tokens, i, "union", "except", "intersect") && i < index:
			low = i + 1
		case depth == 0 && isWord(tokens, i, "union", "except", "intersect"):
			return low, i
		}
	}
	return low, high
}

// aliasShadowsColumn reports whether the query block from low to before high
// gives an expression of its select list the name of one of columns, and reads
// that name without a relation in or after its first GROUP BY, HAVING or ORDER
// BY. There the name may read the alias rather than the column: measured on
// MySQL 26.10 and MariaDB 12.3, `SELECT u.b AS id FROM t LEFT JOIN u USING
// (id) GROUP BY id, u.b` is stored as group by id on MySQL and group by u.b on
// MariaDB, `ORDER BY id` as order by u.b on both, and `SUM(t.a) AS id ...
// HAVING id > 1` as having id > 1 on both. Qualified as the column, each would
// read as a view that groups, filters or orders by t.id, which returns other
// rows, so the USING list is left as written and the view is planned again.
// An alias of the column itself, `t.id AS id`, is gone before the fold reads
// the body (stripDefaultColumnAliases), so it counts as no alias.
func aliasShadowsColumn(body string, tokens []lexer.Token, low, high int, columns []string) bool {
	items, end := selectItems(tokens, low, high)
	var aliases []string
	for _, item := range items {
		alias, ok := itemAlias(tokens, item)
		if !ok {
			continue
		}
		name := body[tokens[alias].Start:tokens[alias].End]
		for _, column := range columns {
			if strings.EqualFold(name, column) {
				aliases = append(aliases, column)
			}
		}
	}
	if len(aliases) == 0 {
		return false
	}
	for i := end; i < high; i++ {
		if isWord(tokens, i, "group", "order") && isWord(tokens, i+1, "by") || isWord(tokens, i, "having") {
			for j := i; j < high; j++ {
				if unqualifiedColumn(body, tokens, j, aliases) {
					return true
				}
			}
			return false
		}
	}
	return false
}

// tokenRange is the tokens from start to before end.
type tokenRange struct{ start, end int }

// selectItems answers the expressions of the select list of the query block
// from low to before high, each with its alias, and the index of the FROM
// that ends the list, or high where none does. The words that may open a
// select list, such as DISTINCT, belong to no expression.
func selectItems(tokens []lexer.Token, low, high int) ([]tokenRange, int) {
	start := low
	for start < high && !isWord(tokens, start, "select") {
		start++
	}
	start++
	for start < high && isWord(tokens, start, "all", "distinct", "distinctrow", "high_priority", "straight_join",
		"sql_small_result", "sql_big_result", "sql_buffer_result", "sql_no_cache", "sql_calc_found_rows") {
		start++
	}
	var items []tokenRange
	depth := 0
	i := start
	for ; i < high; i++ {
		switch {
		case isOperator(tokens, i, "("):
			depth++
		case isOperator(tokens, i, ")"):
			depth--
		case depth == 0 && isOperator(tokens, i, ","):
			items = append(items, tokenRange{start: start, end: i})
			start = i + 1
		}
		if depth == 0 && isWord(tokens, i, "from") {
			break
		}
	}
	return append(items, tokenRange{start: start, end: i}), i
}

// itemAlias answers the alias that ends the select-list expression item, with
// or without AS, and reports whether item has one: it holds an expression in
// front of a name no dot touches.
func itemAlias(tokens []lexer.Token, item tokenRange) (int, bool) {
	alias := item.end - 1
	expression := alias - item.start
	if isWord(tokens, alias-1, "as") {
		expression--
	}
	return alias, expression > 0 && isName(tokens, alias) && !isOperator(tokens, alias-1, ".")
}

// unqualifiedColumn reports whether the token at index reads one of columns
// without a relation: a name no dot touches, that calls nothing and that no
// AS makes an alias.
func unqualifiedColumn(body string, tokens []lexer.Token, index int, columns []string) bool {
	if !isName(tokens, index) || isOperator(tokens, index-1, ".") || isOperator(tokens, index+1, ".") ||
		isOperator(tokens, index+1, "(") || isWord(tokens, index-1, "as") {
		return false
	}
	name := body[tokens[index].Start:tokens[index].End]
	return slices.ContainsFunc(columns, func(column string) bool { return strings.EqualFold(column, name) })
}

// lastNamePart is the last part of a dotted name: the relation of db.t is t.
func lastNamePart(name string) string {
	return name[strings.LastIndex(name, ".")+1:]
}

// bodyEdit replaces the text of a body from start to before end.
type bodyEdit struct {
	start, end int
	text       string
}

// applyEdits is body with edits applied, none of which overlaps another. It
// reads body once, however many edits there are. Of two edits that start at
// one offset, the one that ends first is applied first, so an insertion goes
// before what the other replaces. An edit that starts inside one applied
// before it is left out rather than written over text already replaced.
func applyEdits(body string, edits []bodyEdit) string {
	if len(edits) == 0 {
		return body
	}
	slices.SortFunc(edits, func(a, b bodyEdit) int {
		return cmp.Or(cmp.Compare(a.start, b.start), cmp.Compare(a.end, b.end))
	})
	var b strings.Builder
	b.Grow(len(body))
	at := 0
	for _, edit := range edits {
		if edit.start < at {
			continue
		}
		b.WriteString(body[at:edit.start])
		b.WriteString(edit.text)
		at = edit.end
	}
	b.WriteString(body[at:])
	return b.String()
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

// withoutParentheses is body without the parentheses open and closing; see
// [parenthesesEdits].
func withoutParentheses(body string, open, closing lexer.Token) string {
	return applyEdits(body, parenthesesEdits(body, open, closing))
}

// parenthesesEdits answers the edits that take the parentheses open and
// closing off body, each replaced by a space where it stands between two
// words and left out otherwise. The two must not stand next to each other.
func parenthesesEdits(body string, open, closing lexer.Token) []bodyEdit {
	return []bodyEdit{tokenEdit(body, open), tokenEdit(body, closing)}
}

// tokenEdit answers the edit that takes token off body, which a space
// replaces where the text on both sides of it would otherwise join into one
// word.
func tokenEdit(body string, token lexer.Token) bodyEdit {
	separator := ""
	if token.Start > 0 && token.End < len(body) && isWordByte(body[token.Start-1]) && isWordByte(body[token.End]) {
		separator = " "
	}
	return bodyEdit{start: token.Start, end: token.End, text: separator}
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

// equalityInOrder is body with the two columns of the equality at index
// written the lower first, compared in lower case, where each is a column a
// relation qualifies and the equality is the ON condition of a join or one
// AND-joined conjunct of it; see [joinConjunct]. An equality reads the same
// either way round, and the servers write the one a RIGHT JOIN with a USING
// list joins on in opposite orders: MySQL 26.10 stores `t RIGHT JOIN u USING
// (id)` as u left join t on u.id = t.id, and MariaDB 12.3 as u left join t on
// t.id = u.id, which is the order the USING fold writes.
//
// A comparison anywhere else is left as written. MySQL stores each
// comparison in parentheses, so `SELECT u.b = t.a AS flag` is stored as
// select (u.b = t.a) AS flag; ordered in the stored body alone, the two would
// differ on every plan.
func equalityInOrder(body string, tokens []lexer.Token, index int) (string, bool) {
	if !isOperator(tokens, index, "=") || !qualifiedColumnAt(tokens, index-3) || !qualifiedColumnAt(tokens, index+1) {
		return body, false
	}
	if !joinConjunct(tokens, index-4, index+4) {
		return body, false
	}
	leftStart, leftEnd := tokens[index-3].Start, tokens[index-1].End
	rightStart, rightEnd := tokens[index+1].Start, tokens[index+3].End
	left, right := body[leftStart:leftEnd], body[rightStart:rightEnd]
	if strings.ToLower(left) <= strings.ToLower(right) {
		return body, false
	}
	return body[:leftStart] + right + body[leftEnd:rightStart] + left + body[rightEnd:], true
}

// qualifiedColumnAt reports whether the tokens from index are a name, a dot
// and a name.
func qualifiedColumnAt(tokens []lexer.Token, index int) bool {
	return isName(tokens, index) && isOperator(tokens, index+1, ".") && isName(tokens, index+2)
}

// joinConjunct reports whether the tokens between before and after, both
// left out, are the ON condition of a join or one AND-joined conjunct of it,
// with any parentheses around them: ON, AND or an opening parenthesis comes
// before it, AND or the end of the condition after it, and walking left over
// the conjuncts before it reaches ON ([opensJoinCondition]). Anything else
// next to it, such as the + of t.a + t.id = u.id, binds tighter than the
// comparison and takes a column out of it.
func joinConjunct(tokens []lexer.Token, before, after int) bool {
	for isOperator(tokens, before, "(") && isOperator(tokens, after, ")") {
		before, after = before-1, after+1
	}
	if !isWord(tokens, before, "on", "and") && !isOperator(tokens, before, "(") {
		return false
	}
	if !isWord(tokens, after, "and") && !endsCondition(tokens, after) {
		return false
	}
	return opensJoinCondition(tokens, before)
}

// opensJoinCondition reports whether walking left from the token at index
// reaches the ON of a join over nothing but AND-joined conjuncts and the
// parentheses that group them. A parenthesis or a CASE expression is passed
// whole. An opening parenthesis that groups the condition follows ON, AND or
// another one; after anything else it is a call or a list, and the
// condition is an argument. OR, XOR and || at the condition's own level make
// it a disjunct, and a clause word or a comma there places it outside a join
// condition: in a WHERE clause, a select list, or the branch of a CASE whose
// END comes after it.
func opensJoinCondition(tokens []lexer.Token, index int) bool {
	depth := 0
	for ; index >= 0; index-- {
		switch {
		case isOperator(tokens, index, ")") || isWord(tokens, index, "end"):
			depth++
		case depth > 0 && (isOperator(tokens, index, "(") || isWord(tokens, index, "case")):
			depth--
		case depth > 0:
			continue
		case isWord(tokens, index, "on"):
			return true
		case isOperator(tokens, index, "("):
			if !isWord(tokens, index-1, "on", "and") && !isOperator(tokens, index-1, "(") {
				return false
			}
		case isWord(tokens, index, "or", "xor", "where", "having", "select", "when", "then", "else", "case", "by", "using") ||
			isOperator(tokens, index, "||") || isOperator(tokens, index, ","):
			return false
		}
	}
	return false
}
