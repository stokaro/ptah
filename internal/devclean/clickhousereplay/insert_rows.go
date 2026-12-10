package clickhousereplay

import (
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
// in a list of settings.
type settingAssignment struct {
	name, value int
}

// settingAssignments reads the name = value assignments of a settings list
// whose first name is at index, separated by commas, and returns them with the
// index after the last one. A value is one literal, name or bracketed group,
// with an optional sign, or a call such as disk(...); the list ends at the
// first token that is neither a comma after a value nor a name before an equals
// sign. So in `SETTINGS max_threads = 1 SELECT x FROM s values`, the list ends
// at SELECT, and the alias values is not read as the start of rows.
func settingAssignments(tokens []lexer.Token, index int) ([]settingAssignment, int) {
	var assignments []settingAssignment
	for index+1 < len(tokens) && tokens[index+1].MatchOperatorValue("=") {
		assignment := settingAssignment{name: index, value: index + 2}
		assignments = append(assignments, assignment)
		index = afterSettingValue(tokens, assignment.value)
		if index >= len(tokens) || !tokens[index].MatchOperatorValue(",") {
			return assignments, index
		}
		index++
	}
	return assignments, index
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
		index++
	}
	if index < len(tokens) && isOpeningGroup(tokens[index]) {
		index = closingGroup(tokens, index) + 1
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
