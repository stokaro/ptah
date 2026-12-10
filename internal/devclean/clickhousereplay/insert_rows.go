package clickhousereplay

import (
	"strings"

	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// insertHeaderEnd is the index of the token that ends the header of an INSERT
// whose rows follow it in the statement text: the VALUES keyword, or the format
// name after FORMAT. It reports false for any other statement, and for an
// INSERT whose rows come from a query.
//
// The server reads such rows with the input format rather than the SQL parser,
// so what the guard reads as a statement ends here. Two readers depend on the
// same answer, and that is why the boundary is one function: [serverText] asks
// formatQuery about the header alone, and the guard's own token checks
// ([sqlTokens]) leave the rows out. With two copies, a header the cut
// reads one way and the guard another would be asked about with one text and
// checked with another. Measured on 26.11 and 24.10, `VALUES (1, {'tier': 1})`
// fills a Map column and `FORMAT JSONEachRow {"id": 2}` a row, and in both the
// brace opens data, not a query parameter.
func insertHeaderEnd(tokens []lexer.Token) (int, bool) {
	if !clickHouseKeywordSequenceAt(tokens, 0, "INSERT", "INTO") {
		return 0, false
	}
	index := 2
	if clickHouseKeywordSequenceAt(tokens, index, "TABLE") {
		index++
	}
	_, after := replay.QualifiedIdentifierAt(tokens, index)
	if after <= index {
		return 0, false
	}
	index = after
	if index < len(tokens) && tokens[index].MatchOperatorValue("(") {
		index = closingGroup(tokens, index) + 1
	}
	if clickHouseKeywordSequenceAt(tokens, index, "SETTINGS") {
		_, index = settingAssignments(tokens, index+1)
	}
	switch {
	case clickHouseKeywordSequenceAt(tokens, index, "VALUES"):
		return index, true
	case clickHouseKeywordSequenceAt(tokens, index, "FORMAT") && index+1 < len(tokens):
		return index + 1, true
	}
	return 0, false
}

// sqlTokens is the part of tokens the guard reads as SQL: all of them,
// or the header of an INSERT whose rows follow it; see [insertHeaderEnd].
func sqlTokens(tokens []lexer.Token) []lexer.Token {
	if end, ok := insertHeaderEnd(tokens); ok {
		return tokens[:end+1]
	}
	return tokens
}

// settingAssignment holds the token indexes of one name = value assignment
// in a list of settings. value is [noValue] for a name written without one,
// which 26.11 reads as set to true; 24.10 refuses it as a syntax error.
type settingAssignment struct {
	name, value int
}

// noValue is the value index of a setting written without a value.
const noValue = -1

// settingAssignments reads the assignments of a settings list whose first
// name is at index, separated by commas, and returns them with the index after
// the last one. A value is one literal, name or bracketed group, with an
// optional sign, or a call such as disk(...); a number the lexer splits is one
// value ([afterNumber]). A name with no equals sign after it is an assignment
// when a comma or the end of the list follows it ([endsSettingsList]). The list
// ends at the first token that is neither a comma after an assignment nor the
// start of one. So in `SETTINGS max_threads = 1 SELECT x FROM s values`, the
// list ends at SELECT, and the alias values is not read as the start of rows.
func settingAssignments(tokens []lexer.Token, index int) ([]settingAssignment, int) {
	var assignments []settingAssignment
	for index < len(tokens) {
		next := index + 1
		switch {
		case next < len(tokens) && tokens[next].MatchOperatorValue("="):
			assignments = append(assignments, settingAssignment{name: index, value: next + 1})
			index = afterSettingValue(tokens, next+1)
		case isNameToken(tokens[index]) && (endsSettingsList(tokens, next) || tokens[next].MatchOperatorValue(",")):
			assignments = append(assignments, settingAssignment{name: index, value: noValue})
			index = next
		default:
			return assignments, index
		}
		if index >= len(tokens) || !tokens[index].MatchOperatorValue(",") {
			return assignments, index
		}
		index++
	}
	return assignments, index
}

// endsSettingsList reports a token at index that may follow a settings list
// written without parentheses: the end of the statement, the parenthesis that
// closes a subquery, or a word that begins the clause after the list. Those
// are FORMAT, INTO, UNION, EXCEPT and INTERSECT after a query's settings;
// VALUES, SELECT, WITH and FROM after an INSERT's; and after an engine's
// settings, AS, COMMENT, EMPTY, POPULATE, DEFINER and SQL, or APPEND, TO,
// DEPENDS and ENGINE after the settings of a refreshable materialized view's
// REFRESH clause.
func endsSettingsList(tokens []lexer.Token, index int) bool {
	if index >= len(tokens) || tokens[index].MatchOperatorValue(")") {
		return true
	}
	if tokens[index].Type != lexer.TokenIdentifier {
		return false
	}
	switch strings.ToUpper(tokens[index].Value) {
	case "APPEND", "AS", "COMMENT", "DEFINER", "DEPENDS", "EMPTY", "ENGINE", "EXCEPT", "FORMAT", "FROM",
		"INTERSECT", "INTO", "POPULATE", "SELECT", "SQL", "TO", "UNION", "VALUES", "WITH":
		return true
	default:
		return false
	}
}

// afterSettingValue is the index after the setting value that begins at index.
func afterSettingValue(tokens []lexer.Token, index int) int {
	if index < len(tokens) && (tokens[index].MatchOperatorValue("-") || tokens[index].MatchOperatorValue("+")) {
		index++
	}
	if index >= len(tokens) {
		return index
	}
	if !isOpeningGroup(tokens[index]) {
		index = afterNumber(tokens, index)
	}
	if index < len(tokens) && isOpeningGroup(tokens[index]) {
		index = closingGroup(tokens, index) + 1
	}
	return index
}

// afterNumber is the index after the value token at index and, where that
// token begins a number, after the tokens that continue it. The lexer splits
// 1e3 into 1 and e3, 1.5e-3 into 1.5, e, - and 3, and .5 into a dot and 5,
// where the server reads one number: measured on 26.11 and 24.10, formatQuery
// prints `max_threads = 1e3` as `max_threads = 1000.`. A name, a dot or a sign
// continues the number when it touches the token before it, with no space or
// comment between them.
func afterNumber(tokens []lexer.Token, index int) int {
	first := tokens[index]
	index++
	if !first.MatchOperatorValue(".") && (first.Type != lexer.TokenIdentifier || first.Value == "" ||
		first.Value[0] < '0' || first.Value[0] > '9') {
		return index
	}
	for index < len(tokens) && tokens[index].Start == tokens[index-1].End &&
		(tokens[index].Type == lexer.TokenIdentifier || tokens[index].MatchOperatorValue(".") ||
			tokens[index].MatchOperatorValue("-") || tokens[index].MatchOperatorValue("+")) {
		index++
	}
	return index
}

// isOpeningGroup reports a parenthesis or a bracket that opens a group.
func isOpeningGroup(token lexer.Token) bool {
	return token.MatchOperatorValue("(") || token.MatchOperatorValue("[")
}

// closingGroup returns the index of the parenthesis or bracket that closes the
// one at open, or the last index when none does. Only the kind at open is
// counted, which is what a balanced statement needs.
func closingGroup(tokens []lexer.Token, open int) int {
	opening, closing := "(", ")"
	if tokens[open].MatchOperatorValue("[") {
		opening, closing = "[", "]"
	}
	depth := 0
	for index := open; index < len(tokens); index++ {
		switch {
		case tokens[index].MatchOperatorValue(opening):
			depth++
		case tokens[index].MatchOperatorValue(closing):
			depth--
			if depth == 0 {
				return index
			}
		}
	}
	return len(tokens) - 1
}
