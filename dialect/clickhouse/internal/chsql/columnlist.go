package chsql

import (
	"cmp"
	"errors"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/chtype"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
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
//
// A Nested column of one list is its parts where the other has no column of its
// name: measured on 24.10 and 26.12, a view created with (id UInt64, n Nested(a
// String, b UInt8)) holds the columns id, n.a and n.b, and keeps n whole under
// flatten_nested = 0, as a table does.
func sameColumnList(declared, held string) bool {
	wantColumns, wantOthers := listElements(declared)
	haveColumns, haveOthers := listElements(held)
	want, have := readListColumns(wantColumns), readListColumns(haveColumns)
	return slices.EqualFunc(partsBeside(want, have), partsBeside(have, want), sameColumn) &&
		slices.EqualFunc(wantOthers, haveOthers, sameOtherElement)
}

// partsBeside returns columns with each Nested column that other has no column
// of the same name for replaced by its parts.
func partsBeside(columns, other []listColumn) []listColumn {
	var result []listColumn
	for _, column := range columns {
		if slices.ContainsFunc(other, func(beside listColumn) bool { return beside.name == column.name }) {
			result = append(result, column)
			continue
		}
		result = append(result, column.parts()...)
	}
	return result
}

func readListColumns(elements []string) []listColumn {
	columns := make([]listColumn, len(elements))
	for i, element := range elements {
		columns[i] = readListColumn(element)
	}
	return columns
}

// parts returns the columns the server stores for a Nested column that it
// splits, each with every clause of the column, and the column itself for any
// other type.
func (c listColumn) parts() []listColumn {
	elements, nested := chtype.NestedElements(c.columnType)
	column, spelled := chcolumn.UnquoteIdentifier(c.name)
	if !nested || !spelled {
		return []listColumn{c}
	}
	parts := make([]listColumn, len(elements))
	for i, element := range elements {
		parts[i] = c
		parts[i].name = sqlident.Quote(platform.ClickHouse, column+"."+element.Name)
		parts[i].columnType = "Array(" + element.Type + ")"
	}
	return parts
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
// 1 the server stores for it, a constraint by its name and its condition, and a
// projection by its tokens.
func sameOtherElement(declared, held string) bool {
	if want, readWant := readListIndex(declared); readWant {
		have, readHave := readListIndex(held)
		return readHave && want.name == have.name && sameValue(want.expression, have.expression) &&
			SameExpression(want.indexType, have.indexType) && want.granularity == have.granularity
	}
	if want, readWant := readListConstraint(declared); readWant {
		have, readHave := readListConstraint(held)
		return readHave && want.name == have.name && want.kind == have.kind && sameValue(want.condition, have.condition)
	}
	return SameExpression(declared, held)
}

type listConstraint struct {
	name, kind, condition string
}

// readListConstraint reads `CONSTRAINT <name> CHECK <condition>`, or ASSUME in
// place of CHECK.
func readListConstraint(element string) (listConstraint, bool) {
	tokens := significant(element)
	if otherElement(element) != 1 || len(tokens) < 4 {
		return listConstraint{}, false
	}
	return listConstraint{
		name: spelledName(tokens[1]), kind: strings.ToUpper(tokens[2].Value), condition: element[tokens[3].Start:],
	}, true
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

// sameColumn compares two columns by the rules that compare the columns
// of two tables: the name with its case, the type as [chtype.Canonical] writes
// it, a codec by [SameCodec], a TTL by [SameColumnTTL], a comment as the text
// it spells, and the value as an expression. A declared column without a type
// is none the server holds: it takes the type of its value, which only the
// server knows.
func sameColumn(want, have listColumn) bool {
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
// it, in any order. NULL and NOT NULL can follow the value of the column too.
func readListColumn(element string) listColumn {
	tokens := significant(element)
	if len(tokens) == 0 {
		return listColumn{}
	}
	starts := columnClauses(tokens)
	stated, nullable := withoutNullability(tokens[1:starts[0]])
	column := listColumn{name: spelledName(tokens[0]), columnType: textOf(element, stated)}
	for i, start := range starts[:len(starts)-1] {
		clause := tokens[start+1 : starts[i+1]]
		body := textOf(element, clause)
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
			value, valueNullable := withoutNullability(clause)
			nullable = nullable || valueNullable
			column.kind, column.value = word, textOf(element, value)
		}
	}
	if nullable && column.columnType != "" {
		column.columnType = "Nullable(" + column.columnType + ")"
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

// withoutNullability returns the tokens of a type or of a value without the
// words NULL and NOT NULL after it, and whether they make the column nullable:
// the server stores `String NULL` as Nullable(String). The words are part of the
// value where they are all of it, and in IS NULL and IS NOT NULL.
func withoutNullability(tokens []lexer.Token) ([]lexer.Token, bool) {
	end := len(tokens) - 1
	if end < 1 || !tokens[end].MatchIdentifierValue("NULL") {
		return tokens, false
	}
	nullable := !tokens[end-1].MatchIdentifierValue("NOT")
	if !nullable {
		end--
	}
	if end == 0 || tokens[end-1].MatchIdentifierValue("IS") {
		return tokens, false
	}
	return tokens[:end], nullable
}

func textOf(element string, tokens []lexer.Token) string {
	if len(tokens) == 0 {
		return ""
	}
	return element[tokens[0].Start:tokens[len(tokens)-1].End]
}

func insideParentheses(text string) string {
	return strings.TrimSuffix(strings.TrimPrefix(text, "("), ")")
}
