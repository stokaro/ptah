package chsql

import (
	"cmp"
	"errors"
	"slices"
	"strings"

	"ptah.run/internal/chcolumn"
	"ptah.run/internal/chtype"
	"ptah.run/internal/lexer"
)

// ColumnList returns the column list of a view as a source declares it,
// without the comma the server takes after the last element. It refuses an
// empty element, and a primary key, which the server moves out of the list into
// the clause after the engine.
func ColumnList(text string) (string, error) {
	items := splitList(text, significant(text))
	if len(items) > 1 && items[len(items)-1].text == "" {
		items = items[:len(items)-1]
		text = strings.TrimRight(strings.TrimSpace(text), ",")
	}
	for _, item := range items {
		if item.text == "" {
			return "", errors.New("the column list has an empty element")
		}
		if topLevelIndex(significant(item.text), primaryKeyAt(item.text)) >= 0 {
			return "", errors.New("the column list states PRIMARY KEY; state it after the engine")
		}
	}
	return strings.TrimSpace(text), nil
}

func primaryKeyAt(element string) func(int) bool {
	tokens := significant(element)
	return func(i int) bool {
		return tokens[i].MatchIdentifierValue("PRIMARY") && i+1 < len(tokens) && tokens[i+1].MatchIdentifierValue("KEY")
	}
}

// sameColumnList reports whether a declared column list is the one the server
// holds: the same columns in the same order, and the same indexes, constraints
// and projections. The server stores those after the columns, one kind after
// the other, wherever the author wrote them.
func sameColumnList(declared, held string) bool {
	wantColumns, wantOthers := listElements(declared)
	haveColumns, haveOthers := listElements(held)
	return slices.EqualFunc(wantColumns, haveColumns, sameColumnElement) &&
		slices.EqualFunc(wantOthers, haveOthers, sameOtherElement)
}

// otherElements are the words that open an element that is not a column, in
// the order the server stores the kinds.
var otherElements = []string{"INDEX", "CONSTRAINT", "PROJECTION"}

// listElements splits a column list into its columns and its other elements.
func listElements(list string) (columns, others []string) {
	for _, item := range splitList(list, significant(list)) {
		if otherElement(item.text) < 0 {
			columns = append(columns, item.text)
			continue
		}
		others = append(others, item.text)
	}
	slices.SortStableFunc(others, func(a, b string) int { return cmp.Compare(otherElement(a), otherElement(b)) })
	return columns, others
}

func otherElement(element string) int {
	tokens := significant(element)
	return slices.IndexFunc(otherElements, func(word string) bool {
		return len(tokens) > 0 && tokens[0].MatchIdentifierValue(word)
	})
}

// sameOtherElement compares an index by its parts, a missing GRANULARITY as the
// 1 the server stores for it, and any other element by its tokens.
func sameOtherElement(declared, held string) bool {
	want, readWant := readListIndex(declared)
	have, readHave := readListIndex(held)
	if !readWant || !readHave {
		return SameExpression(declared, held)
	}
	return want.name == have.name && sameValue(want.expression, have.expression) &&
		SameExpression(want.indexType, have.indexType) && want.granularity == have.granularity
}

type listIndex struct {
	name, expression, indexType, granularity string
}

// readListIndex reads `INDEX <name> <expression> TYPE <type> [GRANULARITY <n>]`.
func readListIndex(element string) (listIndex, bool) {
	tokens := significant(element)
	if otherElement(element) != 0 {
		return listIndex{}, false
	}
	typed := topLevelIndex(tokens, func(i int) bool { return i > 2 && tokens[i].MatchIdentifierValue("TYPE") })
	if typed < 0 || typed == len(tokens)-1 {
		return listIndex{}, false
	}
	index := listIndex{
		name: spelledName(tokens[1]), expression: element[tokens[2].Start:tokens[typed-1].End],
		indexType: element[tokens[typed+1].Start:], granularity: "1",
	}
	if last := len(tokens) - 1; last > typed+2 && tokens[last-1].MatchIdentifierValue("GRANULARITY") {
		index.indexType = element[tokens[typed+1].Start:tokens[last-2].End]
		index.granularity = tokens[last].Value
	}
	return index, true
}

// listColumn is one column of a column list, each clause apart. A clause the
// column does not state is empty, and kind is DEFAULT, MATERIALIZED, ALIAS or
// EPHEMERAL.
type listColumn struct {
	name, columnType, kind, value, comment, codec, ttl, statistics, settings string
}

// sameColumnElement compares two columns by the rules that compare the columns
// of two tables: the name with its case, the type as [chtype.Canonical] writes
// it, a codec by [SameCodec], a TTL by [SameColumnTTL], a comment as the text
// it spells, and the value as an expression. A declared column without a type
// takes the type of its value, which only the server knows.
func sameColumnElement(declared, held string) bool {
	want, have := readListColumn(declared), readListColumn(held)
	if want.columnType == "" && want.kind != "" {
		want.columnType = have.columnType
	}
	return want.name == have.name &&
		chtype.Canonical(want.columnType) == chtype.Canonical(have.columnType) &&
		want.kind == have.kind && sameValue(want.value, have.value) &&
		sameStated(want.comment, have.comment, sameLiteral) &&
		sameStated(want.codec, have.codec, SameCodec) &&
		sameStated(want.ttl, have.ttl, SameColumnTTL) &&
		SameExpression(want.statistics, have.statistics) && SameExpression(want.settings, have.settings)
}

// sameStated reports whether both sides leave a clause out, or both state it
// and same holds.
func sameStated(declared, held string, same func(declared, held string) bool) bool {
	if declared == "" || held == "" {
		return declared == held
	}
	return same(declared, held)
}

func sameLiteral(a, b string) bool {
	textA, readA := unquoteLiteral(a)
	textB, readB := unquoteLiteral(b)
	return readA && readB && textA == textB
}

// sameValue reports whether two expressions are one, by their tokens or by the
// operations they hold; see [listItem].
func sameValue(a, b string) bool {
	if SameExpression(a, b) {
		return true
	}
	key := canonical(a)
	return key != "" && key == canonical(b)
}

func spelledName(token lexer.Token) string { return expressionTokens(token.Value)[0] }

// readListColumn reads `<name> [<type>] [NULL|NOT NULL]` and the clauses after
// it, in any order.
func readListColumn(element string) listColumn {
	tokens := significant(element)
	if len(tokens) == 0 {
		return listColumn{}
	}
	starts := columnClauses(tokens)
	column := listColumn{name: spelledName(tokens[0]), columnType: statedType(element, tokens[1:starts[0]])}
	for i, start := range starts[:len(starts)-1] {
		body := ""
		if end := starts[i+1]; end > start+1 {
			body = element[tokens[start+1].Start:tokens[end-1].End]
		}
		switch word := strings.ToUpper(tokens[start].Value); word {
		case "COMMENT":
			column.comment = body
		case "CODEC":
			column.codec = insideParentheses(body)
		case "TTL":
			column.ttl = body
		case "STATISTICS":
			column.statistics = body
		case "SETTINGS":
			column.settings = body
		default:
			column.kind, column.value = word, body
		}
	}
	if column.kind == "EPHEMERAL" && column.value == "" {
		column.value = chcolumn.TypeDefault(column.columnType)
	}
	return column
}

// columnClauses returns the index of the word that opens each clause of a
// column, and the number of tokens last. A word that opens a clause can be a
// column inside a value, as in `DEFAULT ttl`, so it counts only where the
// clause it opens can follow.
func columnClauses(tokens []lexer.Token) []int {
	var starts []int
	depth, valued := 0, false
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("(") || token.MatchOperatorValue("["):
			depth++
			continue
		case token.MatchOperatorValue(")") || token.MatchOperatorValue("]"):
			depth--
			continue
		}
		if depth != 0 || i == 0 {
			continue
		}
		if !valued && slices.ContainsFunc([]string{"DEFAULT", "MATERIALIZED", "ALIAS", "EPHEMERAL"}, token.MatchIdentifierValue) {
			valued = true
			starts = append(starts, i)
			continue
		}
		if opensClause(tokens, i) {
			starts = append(starts, i)
		}
	}
	return append(starts, len(tokens))
}

func opensClause(tokens []lexer.Token, i int) bool {
	if i+1 == len(tokens) {
		return false
	}
	switch token, next := tokens[i], tokens[i+1]; {
	case token.MatchIdentifierValue("COMMENT"):
		return strings.HasPrefix(next.Value, "'")
	case token.MatchIdentifierValue("CODEC"), token.MatchIdentifierValue("STATISTICS"), token.MatchIdentifierValue("SETTINGS"):
		return next.MatchOperatorValue("(")
	case token.MatchIdentifierValue("TTL"):
		return i > 1 && endsOperand(tokens[i-1])
	}
	return false
}

// endsOperand reports whether an expression can end with token, so the word
// after it opens a clause rather than naming an operand.
func endsOperand(token lexer.Token) bool {
	if token.Type == lexer.TokenOperator {
		return token.MatchOperatorValue(")") || token.MatchOperatorValue("]")
	}
	return !slices.ContainsFunc([]string{"DEFAULT", "MATERIALIZED", "ALIAS", "AND", "OR", "NOT"}, token.MatchIdentifierValue)
}

// statedType is the type a column has with the words NULL and NOT NULL after
// it: the server stores `String NULL` as Nullable(String).
func statedType(element string, tokens []lexer.Token) string {
	nullable := false
	if last := len(tokens) - 1; last > 0 && tokens[last].MatchIdentifierValue("NULL") {
		nullable = !tokens[last-1].MatchIdentifierValue("NOT")
		tokens = tokens[:last]
		if !nullable {
			tokens = tokens[:last-1]
		}
	}
	if len(tokens) == 0 {
		return ""
	}
	text := element[tokens[0].Start:tokens[len(tokens)-1].End]
	if nullable {
		return "Nullable(" + text + ")"
	}
	return text
}

func insideParentheses(text string) string {
	return strings.TrimSuffix(strings.TrimPrefix(text, "("), ")")
}
