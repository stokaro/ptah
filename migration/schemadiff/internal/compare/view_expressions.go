package compare

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/internal/lexer"
	"ptah.run/internal/normalize"
)

// foldViewExpressions reads the expressions of a normalized view body in the
// one spelling a server that rewrites them stores, where dialect's descriptor
// states [descriptor.Comparison.ViewExpressionsRewritten]; any other dialect
// gets body unchanged.
//
// MySQL 26.10 stores `SELECT id, ABS(-3) AS b FROM t WHERE a > 1 AND id < 5`
// as select `t`.`id` AS `id`,abs(-(3)) AS `b` from `t` where ((`t`.`a` > 1)
// and (`t`.`id` < 5)), and MariaDB 12.3 stores COUNT(*) as count(0) and a
// derived table's column list as `d`(`c`). The fold is applied to the declared
// and the stored body alike, and each step keeps the query the body asks:
//
//   - a minus before a number or a column in parentheses is written without
//     them, -(3) as -3, and without a space after it; see
//     [unaryMinusOperand];
//   - COUNT(*) is count(0), which counts the same rows;
//   - the parentheses around a whole WHERE, HAVING or ON condition are left
//     out, and so are those around one of its AND or OR operands that holds
//     no OR, XOR or ||, which bind looser than AND: (a > 1) and (b < 5) is a
//     > 1 and b < 5, while (a or b) and c keeps its group; see
//     [conditionWithoutGroup];
//   - the parentheses around a whole select-list expression are left out:
//     (1 - -3) AS m is 1 - -3 AS m;
//   - a derived table is written without AS before its alias and with a space
//     before its column list, and the names the server gives the columns of
//     its query are left out where a column list renames them and nothing
//     else in the query reads them; see [derivedColumnNames];
//   - a window a WINDOW clause names is written where OVER reads it, and the
//     clause is left out, as MariaDB stores it; see [namedWindowInline].
//
// The white space just inside a parenthesis is left out too, as MySQL writes
// a window's ORDER BY with a space before the closing parenthesis, and
// MariaDB writes none between a common table expression and the query after
// it.
func foldViewExpressions(body, dialect string) string {
	if !comparisonOf(dialect).ViewExpressionsRewritten {
		return body
	}
	quoting := normalize.QuotingOf(dialect)
	for range len(body) {
		edits := expressionEdits(body, viewTokens(body, dialect))
		if len(edits) == 0 {
			break
		}
		body = applyEdits(body, edits)
	}
	body = operatorSpacing(body, viewTokens(body, dialect))
	return collapseWhitespaceOutsideQuotedSQL(parenthesisSpacing(body, quoting), quoting)
}

// operatorSpacing inserts the spaces the server writes around binary
// operators. Token boundaries keep literal text and exponents intact. The
// lexer emits each operator character separately, even in >= and <=>.
func operatorSpacing(body string, tokens []lexer.Token) string {
	var edits []bodyEdit
	for i := 1; i+1 < len(tokens); i++ {
		token := tokens[i]
		if token.Type != lexer.TokenOperator || !strings.ContainsAny(token.Value, "=<>!+-*/%&|^") {
			continue
		}
		prev := tokens[i-1]
		if prev.Type == lexer.TokenOperator && !prev.MatchOperatorValue(")") ||
			isWord(tokens, i-1, "select", "distinct", "all", "where", "and", "or", "by", "on", "then", "else", "when", "having", "between", "interval") {
			continue
		}
		end := i
		for end+1 < len(tokens) && tokens[end].End == tokens[end+1].Start {
			op := body[token.Start:tokens[end+1].End]
			if !compoundViewOperator(op) {
				break
			}
			end++
		}
		if token.Start == prev.End {
			edits = append(edits, bodyEdit{start: prev.End, end: prev.End, text: " "})
		}
		i = end
		if i+1 < len(tokens) && tokens[i].End == tokens[i+1].Start {
			edits = append(edits, bodyEdit{start: tokens[i].End, end: tokens[i].End, text: " "})
		}
	}
	return applyEdits(body, edits)
}

func compoundViewOperator(op string) bool {
	switch op {
	case ">=", "<=", "<=>", "!=", "<>", "<<", ">>", "||", "&&", "->", "->>":
		return true
	}
	return false
}

// expressionEdits answers the edits of one pass of [foldViewExpressions]
// over body: at each token, those of the first step that applies there. A
// step whose edits touch an edit an earlier token took waits for the next
// pass, which reads the body they leave. So each pass costs one reading of
// the body, and a body takes as many passes as its steps nest deep, not one
// for each step.
//
// The steps are tried on a token in the order they are listed here. Each
// answers the edits that apply it at the token at index, none where it does
// not apply there.
func expressionEdits(body string, tokens []lexer.Token) []bodyEdit {
	starts := selectItemStarts(tokens)
	folds := []func(body string, tokens []lexer.Token, index int) []bodyEdit{
		unaryMinusOperand,
		countStarAsZero,
		conditionWithoutGroup,
		func(body string, tokens []lexer.Token, index int) []bodyEdit {
			return selectItemWithoutParentheses(body, tokens, index, starts)
		},
		derivedColumnNames,
		namedWindowInline,
	}
	var taken []bodyEdit
	for i := range tokens {
		for _, fold := range folds {
			if edits := fold(body, tokens, i); len(edits) > 0 {
				taken = takeEdits(taken, edits)
				break
			}
		}
	}
	return taken
}

// takeEdits is taken with edits added where none of them touches an edit of
// taken, and taken alone otherwise. An edit that only touches another one
// waits too: a removed parenthesis leaves a space where the bytes on both
// sides of it are words, and a neighbor removed in the same pass would change
// what those bytes are.
func takeEdits(taken, edits []bodyEdit) []bodyEdit {
	for _, edit := range edits {
		if slices.ContainsFunc(taken, func(other bodyEdit) bool { return edit.start <= other.end && other.start <= edit.end }) {
			return taken
		}
	}
	return append(taken, edits...)
}

// unaryMinusOperand answers the edits that write the minus at index next to
// its operand: without the parentheses around a number or a column, as MySQL
// 26.10 stores ABS(-3) as abs(-(3)) and -id as -(`t`.`id`), and without the
// space before any other operand, which reads as one token either way. Both
// read alike after a minus that subtracts too. A minus before another minus
// keeps the space, which written next to it would open a comment.
func unaryMinusOperand(_ string, tokens []lexer.Token, index int) []bodyEdit {
	if !isOperator(tokens, index, "-") {
		return nil
	}
	if isOperator(tokens, index+1, "(") {
		closing := matchingParenthesis(tokens, index+1)
		if closing < 0 || !singleOperand(tokens, index+2, closing) || isWord(tokens, closing+1, "collate") {
			return nil
		}
		return []bodyEdit{
			{start: tokens[index].End, end: tokens[index+2].Start},
			{start: tokens[closing-1].End, end: tokens[closing].End},
		}
	}
	if index+1 < len(tokens) && tokens[index+1].Start > tokens[index].End && !isOperator(tokens, index+1, "-") {
		return []bodyEdit{{start: tokens[index].End, end: tokens[index+1].Start}}
	}
	return nil
}

// singleOperand reports whether the tokens from low to before high are one
// number or one column: names and dots, each written right after the one
// before it, as 3, 1.5e3 and t.id are lexed.
func singleOperand(tokens []lexer.Token, low, high int) bool {
	if low >= high {
		return false
	}
	for i := low; i < high; i++ {
		if tokens[i].Type != lexer.TokenIdentifier && !isOperator(tokens, i, ".") {
			return false
		}
		if i > low && tokens[i].Start != tokens[i-1].End {
			return false
		}
	}
	return !isWord(tokens, low, "select", "from", "where", "and", "or", "not", "null", "case")
}

// countStarAsZero answers the edit that writes the COUNT(*) at index as
// count(0), as MySQL 26.10 and MariaDB 12.3 store it, and COUNT(1) as well, as
// TiDB 8.5 stores it: each counts every row. A name after AS is a column's
// name, not a call, and keeps its spelling.
func countStarAsZero(_ string, tokens []lexer.Token, index int) []bodyEdit {
	if !isWord(tokens, index, "count") || !isOperator(tokens, index+1, "(") || !countsEveryRow(tokens, index+2) ||
		!isOperator(tokens, index+3, ")") || isOperator(tokens, index-1, ".") || isWord(tokens, index-1, "as") {
		return nil
	}
	return []bodyEdit{{start: tokens[index+2].Start, end: tokens[index+2].End, text: "0"}}
}

// countsEveryRow reports the argument of a COUNT that counts every row: the
// star, or the literal 1.
func countsEveryRow(tokens []lexer.Token, index int) bool {
	return isOperator(tokens, index, "*") || index < len(tokens) && tokens[index].Value == "1"
}

// conditionWithoutGroup answers the edits that take off the parentheses at
// index where they hold a whole WHERE, HAVING or ON condition, or an operand of an AND or an
// OR that holds no OR, XOR, || or :=, which bind looser than AND; see
// [holdsLooserThanAnd]. A group that holds a subquery is left as written, and
// so is one an AND of a BETWEEN stands next to.
func conditionWithoutGroup(body string, tokens []lexer.Token, index int) []bodyEdit {
	if !isOperator(tokens, index, "(") || isWord(tokens, index+1, "select", "with", "values", "table") {
		return nil
	}
	closing := matchingParenthesis(tokens, index)
	if closing <= index+1 {
		return nil
	}
	opens := isWord(tokens, index-1, "where", "having", "on")
	ends := endsCondition(tokens, closing+1)
	if opens && ends {
		return parenthesesEdits(body, tokens[index], tokens[closing])
	}
	before := opens || isWord(tokens, index-1, "or") || isWord(tokens, index-1, "and") && logicalAnd(tokens, index-1)
	after := ends || isWord(tokens, closing+1, "or") || isWord(tokens, closing+1, "and") && logicalAnd(tokens, closing+1)
	if !before || !after || holdsLooserThanAnd(tokens, index, closing) {
		return nil
	}
	return parenthesesEdits(body, tokens[index], tokens[closing])
}

// holdsLooserThanAnd reports whether the parentheses at open and closing
// hold, at their own level, an operator that binds looser than AND, or a
// comma, which makes them a row.
func holdsLooserThanAnd(tokens []lexer.Token, open, closing int) bool {
	depth := 0
	for i := open + 1; i < closing; i++ {
		switch {
		case isOperator(tokens, i, "("):
			depth++
		case isOperator(tokens, i, ")"):
			depth--
		case depth > 0:
		case isWord(tokens, i, "or", "xor"), isOperator(tokens, i, "||"), isOperator(tokens, i, ":="), isOperator(tokens, i, ","):
			return true
		}
	}
	return false
}

// logicalAnd reports whether the AND at index joins two conditions rather
// than the bounds of a BETWEEN: walking left at its own level, another AND,
// an OR or the start of the condition comes before a BETWEEN does.
func logicalAnd(tokens []lexer.Token, index int) bool {
	depth := 0
	for i := index - 1; i >= 0; i-- {
		switch {
		case isOperator(tokens, i, ")"):
			depth++
		case isOperator(tokens, i, "("):
			if depth == 0 {
				return true
			}
			depth--
		case depth > 0:
		case isWord(tokens, i, "between"):
			return false
		case isWord(tokens, i, "and", "or", "xor", "where", "having", "on", "when", "then", "else", "select"),
			isOperator(tokens, i, ","):
			return true
		}
	}
	return true
}

// selectItemWithoutParentheses answers the edits that take off the
// parentheses at index where they hold a whole expression of a select list,
// before its alias, as MySQL 26.10 stores (1 - -(3)) AS `m` for 1 - -3 AS m.
// A subquery and a row keep them. starts says which tokens start an
// expression of a select list; see [selectItemStarts].
func selectItemWithoutParentheses(body string, tokens []lexer.Token, index int, starts []bool) []bodyEdit {
	if !isOperator(tokens, index, "(") || isWord(tokens, index+1, "select", "with", "values", "table") || !starts[index] {
		return nil
	}
	closing := matchingParenthesis(tokens, index)
	if closing <= index+1 || holdsComma(tokens, index, closing) || !endsSelectItem(tokens, closing+1) {
		return nil
	}
	return parenthesesEdits(body, tokens[index], tokens[closing])
}

// selectItemStarts answers, for each of tokens, whether it starts an
// expression of a select list: SELECT, DISTINCT or ALL comes right before it,
// or a comma of a select list, one at a level of parentheses where SELECT
// comes last of SELECT and the words that start another clause. A
// parenthesis that opens inside the list holds no such comma until a SELECT
// of its own. Read in one pass over the tokens, so a list of n expressions
// costs n steps rather than one walk back to SELECT from each.
func selectItemStarts(tokens []lexer.Token) []bool {
	starts := make([]bool, len(tokens)+1)
	listed := []bool{false}
	for i := range tokens {
		top := len(listed) - 1
		switch {
		case isOperator(tokens, i, "("):
			listed = append(listed, false)
		case isOperator(tokens, i, ")"):
			listed = listed[:max(top, 1)]
		case isWord(tokens, i, "select"):
			listed[top] = true
		case isWord(tokens, i, "from", "where", "group", "by", "having", "order", "limit", "on", "using", "join",
			"into", "values", "set", "window", "partition", "over", "in"):
			listed[top] = false
		case isOperator(tokens, i, ","):
			starts[i+1] = listed[top]
		}
		if isWord(tokens, i, "select", "distinct", "all") {
			starts[i+1] = true
		}
	}
	return starts[:len(tokens)]
}

// endsSelectItem reports whether an expression of a select list may end
// before the token at index: an alias, with or without AS, then a comma,
// FROM or the end of the query, or one of those right away.
func endsSelectItem(tokens []lexer.Token, index int) bool {
	if isWord(tokens, index, "as") {
		index++
		if index < len(tokens) && (tokens[index].Type == lexer.TokenIdentifier || tokens[index].Type == lexer.TokenString) {
			index++
		}
	} else if isName(tokens, index) && !isWord(tokens, index, "from", "union", "except", "intersect", "into", "for", "window") {
		index++
	}
	return index >= len(tokens) || isOperator(tokens, index, ",") || isOperator(tokens, index, ")") ||
		tokens[index].Type == lexer.TokenSemicolon || isWord(tokens, index, "from", "union", "except", "intersect", "into", "for")
}

// holdsComma reports whether the parentheses at open and closing hold a
// comma at their own level.
func holdsComma(tokens []lexer.Token, open, closing int) bool {
	depth := 0
	for i := open + 1; i < closing; i++ {
		switch {
		case isOperator(tokens, i, "("):
			depth++
		case isOperator(tokens, i, ")"):
			depth--
		case depth == 0 && isOperator(tokens, i, ","):
			return true
		}
	}
	return false
}

// derivedColumnNames answers the edits that write the derived table whose
// query opens at index as MySQL 26.10 stores it: without AS before its alias, and,
// where a column list follows the alias, with a space before the list and
// without the names the select lists of its query give their columns.
//
// The server names each column of a derived table's query, `(SELECT 4) AS d
// (c)` as (select 4 AS `4`) `d` (`c`), and MariaDB 12.3 writes `d`(`c`). A
// column list renames every column, so the names are not part of the query,
// unless the query reads one itself, as `ORDER BY k` reads the column named
// k: a name the query spells anywhere but in the expression it names is
// kept. Only a name written after AS is taken off; see [derivedItemAliases].
func derivedColumnNames(body string, tokens []lexer.Token, index int) []bodyEdit {
	if !isOperator(tokens, index, "(") || !isWord(tokens, index+1, "select", "with", "values", "table") || !followsFrom(tokens, index) {
		return nil
	}
	closing := matchingParenthesis(tokens, index)
	if closing < 0 {
		return nil
	}
	var edits []bodyEdit
	alias := closing + 1
	if isWord(tokens, alias, "as") && isName(tokens, alias+1) {
		edits = append(edits, bodyEdit{start: tokens[alias].Start, end: tokens[alias+1].Start})
		alias++
	}
	if !isName(tokens, alias) || !isOperator(tokens, alias+1, "(") {
		return edits
	}
	if tokens[alias+1].Start == tokens[alias].End {
		edits = append(edits, bodyEdit{start: tokens[alias].End, end: tokens[alias].End, text: " "})
	}
	for _, name := range derivedItemAliases(body, tokens, index+1, closing) {
		if occurrences(body, tokens, index+1, name.start, name.value)+occurrences(body, tokens, name.to, closing, name.value) == 0 {
			edits = append(edits, bodyEdit{start: tokens[name.from-1].End, end: tokens[name.to-1].End})
		}
	}
	return edits
}

// followsFrom reports whether the relation that starts at index is one of a
// FROM clause: FROM or JOIN comes right before it, or a comma that separates
// two relations.
func followsFrom(tokens []lexer.Token, index int) bool {
	return isWord(tokens, index-1, "from", "join") || isOperator(tokens, index-1, ",") && joinsRelations(tokens, index-1)
}

// itemName is the alias that ends the select-list expression that starts at
// start: the tokens from from to before to, AS included, and the name they
// give.
type itemName struct {
	start, from, to int
	value           string
}

// derivedItemAliases answers the alias written after AS of each expression of
// each select list of the query from low to before high, at the query's own
// level: the list after SELECT and the list of every branch a UNION, EXCEPT
// or INTERSECT adds.
//
// An alias without AS is not answered. The server writes every alias after
// AS, and without it the last name of an expression is not told apart from an
// operand: the 1 of `a + 1`, the b of `a - b` and the DAY of `INTERVAL 1 DAY`
// would be taken off as names, and `a + 1` would read as `a + 2`. A declared
// alias without AS stays, and the view is replaced rather than read as a
// query it does not ask.
func derivedItemAliases(body string, tokens []lexer.Token, low, high int) []itemName {
	var names []itemName
	start := low
	depth := 0
	for i := low; i <= high; i++ {
		switch {
		case i == high, depth == 0 && isWord(tokens, i, "union", "except", "intersect"):
			items, _ := selectItems(tokens, start, i)
			for _, item := range items {
				if name, ok := aliasOf(body, tokens, item); ok && isWord(tokens, name.from, "as") {
					names = append(names, name)
				}
			}
			start = i + 1
		case isOperator(tokens, i, "("):
			depth++
		case isOperator(tokens, i, ")"):
			depth--
		}
	}
	return names
}

// aliasOf answers the alias that ends the select-list expression item, a
// name or, after AS, a string as the server writes a name that holds white
// space, and reports whether item has one.
func aliasOf(body string, tokens []lexer.Token, item tokenRange) (itemName, bool) {
	last := item.end - 1
	if last <= item.start {
		return itemName{}, false
	}
	quoted := tokens[last].Type == lexer.TokenString && isWord(tokens, last-1, "as")
	if !quoted {
		if _, ok := itemAlias(tokens, item); !ok {
			return itemName{}, false
		}
	}
	from := last
	if isWord(tokens, last-1, "as") {
		from--
	}
	if from <= item.start {
		return itemName{}, false
	}
	return itemName{start: item.start, from: from, to: item.end, value: unquotedName(body[tokens[last].Start:tokens[last].End])}, true
}

// occurrences counts the names and strings from low to before high that
// spell name, compared in either case without their quotes.
func occurrences(body string, tokens []lexer.Token, low, high int, name string) int {
	count := 0
	for i := low; i < high; i++ {
		if tokens[i].Type != lexer.TokenIdentifier && tokens[i].Type != lexer.TokenString {
			continue
		}
		if strings.EqualFold(unquotedName(body[tokens[i].Start:tokens[i].End]), name) {
			count++
		}
	}
	return count
}

// unquotedName is name without the quotes around it, if any.
func unquotedName(name string) string {
	if len(name) >= 2 && strings.ContainsRune("`\"'", rune(name[0])) && name[len(name)-1] == name[0] {
		return name[1 : len(name)-1]
	}
	return name
}

// namedWindowInline answers the edits that leave out the WINDOW clause at
// index and write each window it names where OVER reads it, as MariaDB 12.3 stores `SUM(a)
// OVER w ... WINDOW w AS (ORDER BY id)` as sum(a) over (order by id): OVER w
// reads the window, and OVER (w ROWS ...) the window followed by what it
// adds. A window that reads another window, and a query that reads a name
// the clause does not give, are left as written.
func namedWindowInline(body string, tokens []lexer.Token, index int) []bodyEdit {
	if !isWord(tokens, index, "window") || !isName(tokens, index+1) || !isWord(tokens, index+2, "as") ||
		!isOperator(tokens, index+3, "(") {
		return nil
	}
	low, high := queryBlock(tokens, index)
	if low < 0 {
		return nil
	}
	windows, end, ok := namedWindows(body, tokens, index+1, high)
	if !ok {
		return nil
	}
	edits := []bodyEdit{{start: tokens[index].Start, end: endOfClause(tokens, end, body), text: ""}}
	for i := low; i < index; i++ {
		edit, reads, known := windowRead(tokens, i, windows)
		if !known {
			return nil
		}
		if reads {
			edits = append(edits, edit)
		}
	}
	return edits
}

// namedWindows reads the definitions of a WINDOW clause from index, each a
// name, AS and a window in parentheses, separated by commas, and answers
// each window by its name in lower case, the index after the clause, and
// false where the clause reads otherwise, ends after high, or a window reads
// another window of the clause.
func namedWindows(body string, tokens []lexer.Token, index, high int) (map[string]string, int, bool) {
	windows := make(map[string]string)
	var firstWords []string
	for {
		if !isName(tokens, index) || !isWord(tokens, index+1, "as") || !isOperator(tokens, index+2, "(") {
			return nil, 0, false
		}
		closing := matchingParenthesis(tokens, index+2)
		if closing < 0 || closing >= high {
			return nil, 0, false
		}
		windows[strings.ToLower(tokens[index].Value)] = strings.TrimSpace(body[tokens[index+2].End:tokens[closing].Start])
		if closing > index+3 {
			firstWords = append(firstWords, strings.ToLower(tokens[index+3].Value))
		}
		index = closing + 1
		if !isOperator(tokens, index, ",") {
			break
		}
		index++
	}
	for _, word := range firstWords {
		if _, refers := windows[word]; refers {
			return nil, 0, false
		}
	}
	return windows, index, true
}

// windowRead answers the edit that writes the window an OVER at index reads
// by name as the window itself, and whether it reads one by name. It answers
// false for known where the name is none of windows.
func windowRead(tokens []lexer.Token, index int, windows map[string]string) (edit bodyEdit, reads, known bool) {
	if !isWord(tokens, index, "over") {
		return bodyEdit{}, false, true
	}
	name, text := index+1, "(%s)"
	if isOperator(tokens, index+1, "(") {
		name, text = index+2, "%s"
		if isWord(tokens, name, "partition", "order", "rows", "range", "groups") {
			return bodyEdit{}, false, true
		}
	}
	if !isName(tokens, name) {
		return bodyEdit{}, false, true
	}
	spec, ok := windows[strings.ToLower(tokens[name].Value)]
	if !ok {
		return bodyEdit{}, false, false
	}
	return bodyEdit{start: tokens[name].Start, end: tokens[name].End, text: fmt.Sprintf(text, spec)}, true, true
}

// endOfClause is the offset in body where the clause that ends before the
// token at index ends: the start of that token, or the end of body.
func endOfClause(tokens []lexer.Token, index int, body string) int {
	if index < len(tokens) {
		return tokens[index].Start
	}
	return len(body)
}

// parenthesisSpacing is value without the white space right after an opening
// parenthesis and right before a closing one, outside quoted text, and with a
// space between a closing parenthesis and a word right after it.
func parenthesisSpacing(value string, quoting normalize.Quoting) string {
	var b strings.Builder
	for i := 0; i < len(value); i++ {
		if value[i] == '\'' || value[i] == '"' {
			i = copyQuotedSQL(&b, value, i, quoting)
			continue
		}
		switch {
		case isSQLWhitespace(value[i]) && nextNonSpaceIs(value, i, ')'):
			continue
		case isSQLWhitespace(value[i]) && b.Len() > 0 && strings.HasSuffix(b.String(), "("):
			continue
		case value[i] == ')' && i+1 < len(value) && isSQLIdentifierByte(value[i+1]):
			b.WriteString(") ")
			continue
		}
		b.WriteByte(value[i])
	}
	return b.String()
}

// nextNonSpaceIs reports whether the first byte after the white space that
// starts at index is want.
func nextNonSpaceIs(value string, index int, want byte) bool {
	for index < len(value) && isSQLWhitespace(value[index]) {
		index++
	}
	return index < len(value) && value[index] == want
}
