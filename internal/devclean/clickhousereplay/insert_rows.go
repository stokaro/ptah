package clickhousereplay

import (
	"strings"

	"ptah.run/core/platform"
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

// With allow_settings_after_format_in_insert on, the server reads a SETTINGS
// list written after an INSERT's format name, or after its VALUES keyword, as
// SQL. Measured on 26.11 and 24.10 over one session: after `SET
// allow_settings_after_format_in_insert = 1`, `INSERT INTO s FORMAT CSV
// SETTINGS input_format_record_errors_file_path = 'x.log',
// input_format_allow_errors_num = 5` with one bad row writes user_files/x.log,
// and `INSERT INTO s VALUES SETTINGS max_threads = 2 ('b')` stores the row.
// The guard reads the text after the format name or VALUES as rows
// ([insertHeaderEnd]), so it reads no setting there, and a user profile or the
// connection can turn the setting on without a statement of the migration.
// So a run that does not trust its SQL refuses rows that begin with the bare
// word SETTINGS, whatever the session says.

// refuseSettingsAfterRowsStart refuses an INSERT whose rows follow its header
// and begin with the bare word SETTINGS, after any comment, in any letter
// case. The caller calls it on a run that does not trust its SQL only.
func refuseSettingsAfterRowsStart(tokens []lexer.Token) error {
	end, ok := insertHeaderEnd(tokens)
	if !ok || !keywordAt(tokens, end+1, "SETTINGS") {
		return nil
	}
	return &replay.Refusal{
		Dialect:   platform.ClickHouse,
		Operation: "SETTINGS after FORMAT or VALUES",
		Reason: "with allow_settings_after_format_in_insert on, which a user profile or the connection can set, " +
			"the server reads that list as settings of the statement, where the guard reads it as the statement's rows",
		Remedy: "write the settings before FORMAT or VALUES, or quote the first value of the rows",
	}
}

// settingAssignment is one name = value assignment in a list of settings.
type settingAssignment struct {
	// name is the setting's name as the server reads it ([settingName]).
	name string
	// value is the index of the value's first token, or [noValue] for a name
	// written without one, which 26.11 reads as a boolean set to true; 24.10
	// refuses it as a syntax error.
	value int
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
		name, next := settingName(tokens, index)
		switch {
		case next < len(tokens) && tokens[next].MatchOperatorValue("="):
			assignments = append(assignments, settingAssignment{name: name, value: next + 1})
			index = afterSettingValue(tokens, next+1)
		case isNameToken(tokens[index]) && (endsSettingsList(tokens, next) || tokens[next].MatchOperatorValue(",")):
			assignments = append(assignments, settingAssignment{name: name, value: noValue})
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

// settingName reads the setting name that begins at index and returns it with
// the index after it: the name without its quotes, and a dotted name as its
// parts joined by dots. Measured on 26.11 and 24.10, `SELECT
// getSetting('max_threads') SETTINGS SQL_a.b = 1, max_threads = 2` returns 2:
// the server reads SQL_a.b as one custom setting and the list goes on, so a
// reader that stopped at the dot would not see the settings after it.
func settingName(tokens []lexer.Token, index int) (string, int) {
	parts := []string{tokenText(tokens[index])}
	index++
	for index+1 < len(tokens) && tokens[index].MatchOperatorValue(".") && isNameToken(tokens[index+1]) {
		parts = append(parts, tokenText(tokens[index+1]))
		index += 2
	}
	return strings.Join(parts, "."), index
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
