package clickhousereplay

import (
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// A settings list is items separated by commas, each a name with an optional
// = value. Measured on 26.11 and 24.10, the server takes as a value an
// optional sign and one literal (a number, a string, NULL, true, DEFAULT, inf
// or nan), or a disk(...) call, in SET, a query's SETTINGS, a table's
// SETTINGS, MODIFY SETTING and an INSERT's SETTINGS alike; it refuses an
// expression such as 1 + 1, a cast, a map, an array, a tuple and any other
// call. 26.11 takes a name with no value too, the setting set to true, so
// `SETTINGS a, disk = disk(...)` is a list of two items there; 24.10 refuses it.
//
// The guard reads every list to its end. A list that ends where the server
// reads neither the end of the statement nor a clause the list can stand
// before is refused rather than read in part: a reader that stops early and
// accepts the rest does not see a setting written after the place it
// stopped.

// noSettingValue marks a settingItem with no value.
const noSettingValue = -1

// settingItem holds the token indexes of one item in a list of settings: its
// name and the first token of its value, or noSettingValue for a name alone.
type settingItem struct {
	name, value int
}

// settingListStart is where a list of settings begins: the words that open
// it, as the refusal names them, and the index of its first name.
type settingListStart struct {
	opening string
	first   int
}

// settingListStarts returns where each list of settings in tokens begins: the
// items of a SET statement other than SET ROLE and SET DEFAULT ROLE, of MODIFY
// SETTING, and after each SETTINGS
// keyword, which a table, a column, a view's inner engine, a database, a
// dictionary and a query take, its list parenthesized or not. SETTINGS where a
// name stands is a column or a table called settings, and opens no list; see
// [namePrecedes]. An implicit alias called settings, as in `FROM t settings
// JOIN u`, stands where a list can, and its list is refused.
func settingListStarts(tokens []lexer.Token) []settingListStart {
	var starts []settingListStart
	if clickHouseKeywordSequenceAt(tokens, 0, "SET") && !clickHouseKeywordSequenceAt(tokens, 1, "ROLE") &&
		!clickHouseKeywordSequenceAt(tokens, 1, "DEFAULT", "ROLE") {
		starts = append(starts, settingListStart{opening: "SET", first: 1})
	}
	for index := range tokens {
		switch {
		case clickHouseKeywordSequenceAt(tokens, index, "SETTINGS") && (index == 0 || !namePrecedes(tokens[index-1])):
			first := index + 1
			if first < len(tokens) && tokens[first].MatchOperatorValue("(") {
				first++
			}
			starts = append(starts, settingListStart{opening: "SETTINGS", first: first})
		case clickHouseKeywordSequenceAt(tokens, index, "MODIFY", "SETTING"):
			starts = append(starts, settingListStart{opening: "MODIFY SETTING", first: index + 2})
		}
	}
	return starts
}

// namePrecedes reports a token after which the statement holds a name, so a
// SETTINGS there is a column or a table called settings: an operator other
// than a closing bracket or the star of SELECT *, as in `(settings String,`
// and `a = 1, settings = 2`, or a word that a name follows, as in ADD COLUMN
// settings and SELECT settings. A SETTINGS clause follows the end of an
// expression or a clause instead: a name, a literal, a closing bracket or a
// word such as FINAL.
func namePrecedes(token lexer.Token) bool {
	if token.Type == lexer.TokenOperator {
		return !token.MatchOperatorValue(")") && !token.MatchOperatorValue("]") &&
			!token.MatchOperatorValue("}") && !token.MatchOperatorValue("*")
	}
	if token.Type != lexer.TokenIdentifier || strings.HasPrefix(token.Value, "`") {
		return false
	}
	switch replay.NormalizedIdentifier(token) {
	case "ALIAS", "AND", "AS", "BETWEEN", "BY", "CASE", "CLUSTER", "COLUMN", "CONSTRAINT",
		"DATABASE", "DEFAULT", "DICTIONARY", "DISTINCT", "ELSE", "EPHEMERAL", "EXISTS", "FROM",
		"HAVING", "ILIKE", "IN", "INDEX", "INTO", "IS", "JOIN", "KEY", "LIKE", "MATERIALIZED",
		"NOT", "ON", "OR", "PARTITION", "PREWHERE", "PROJECTION", "RECURSIVE", "SELECT",
		"STATISTICS", "TABLE", "TABLES", "THEN", "TO", "TTL", "UPDATE", "USING", "VIEW", "WHEN",
		"WHERE", "WITH":
		return true
	default:
		return false
	}
}

// settingList reads the list of settings whose first name is at index and
// returns its items with the index of the token after the list. It reports
// false, and no items, where the token at index is not a name, since no list
// the server reads starts there. A name followed by anything is read as an
// item, so in `SETTINGS table_disk ORDER BY x` the list is table_disk alone
// and ends at ORDER, which [refuseUnreadableSettingList] refuses.
func settingList(tokens []lexer.Token, index int) ([]settingItem, int, bool) {
	if !isSettingName(tokens, index) {
		return nil, index, false
	}
	var items []settingItem
	for {
		item := settingItem{name: index, value: noSettingValue}
		index++
		if index < len(tokens) && tokens[index].MatchOperatorValue("=") {
			item.value = index + 1
			index = afterSettingValue(tokens, item.value)
		}
		items = append(items, item)
		if index >= len(tokens) || !tokens[index].MatchOperatorValue(",") || !isSettingName(tokens, index+1) {
			return items, index, true
		}
		index++
	}
}

// isSettingName reports a token at index that can name a setting: a word,
// bare, in backticks or in double quotes, which ClickHouse reads as a name.
func isSettingName(tokens []lexer.Token, index int) bool {
	return index < len(tokens) &&
		(tokens[index].Type == lexer.TokenIdentifier || tokens[index].Type == lexer.TokenString)
}

// afterSettingValue is the index after the setting value that begins at index:
// an optional sign, then one token or a bracketed group, then an optional
// call's arguments, which is more than the server takes and so reads every
// value it does.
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

// endsSettingList reports whether the token at index is one a settings list
// can end at: the end of the statement, a semicolon, the parenthesis that
// closes a parenthesized list or a subquery, the parenthesis that opens an
// INSERT's query, or a clause the server reads after a list. Measured on 26.11
// and 24.10: COMMENT, AS and EMPTY after a table's SETTINGS; POPULATE, EMPTY,
// DEFINER, SQL SECURITY, TO, APPEND TO and ENGINE after a materialized view's;
// INNER, ENGINE, WATERMARK, ALLOWED_LATENESS and POPULATE after a window
// view's; FORMAT, UNION, EXCEPT, INTERSECT, INTO OUTFILE and PARALLEL WITH
// after a query's; SELECT, WITH, VALUES and FORMAT after an INSERT's; and
// SETTINGS after MODIFY SETTING. ORDER BY, PARTITION BY, PRIMARY KEY, SAMPLE
// BY and TTL after a table's SETTINGS are refused by both.
func endsSettingList(tokens []lexer.Token, index int) bool {
	if index >= len(tokens) {
		return true
	}
	token := tokens[index]
	switch {
	case token.MatchOperatorValue(";"), token.MatchOperatorValue(")"):
		return true
	case token.MatchOperatorValue("("):
		return clickHouseKeywordSequenceAt(tokens, index+1, "SELECT") ||
			clickHouseKeywordSequenceAt(tokens, index+1, "WITH")
	}
	for _, clause := range settingListClauses {
		if clickHouseKeywordSequenceAt(tokens, index, clause) {
			return true
		}
	}
	return false
}

// settingListClauses are the words that open a clause a settings list can
// stand before; see [endsSettingList].
var settingListClauses = []string{
	"ALLOWED_LATENESS", "APPEND", "AS", "COMMENT", "DEFINER", "EMPTY", "ENGINE", "EXCEPT",
	"FORMAT", "INNER", "INTERSECT", "INTO", "PARALLEL", "POPULATE", "SELECT", "SETTINGS",
	"SQL", "TO", "UNION", "VALUES", "WATERMARK", "WITH",
}

// refuseUnreadableSettingList refuses a statement with a settings list that
// ends at a token no list ends at, such as the + of `a = 1 + 1` or the second
// name of `a = 1 b = 2`. The server refuses each such list it was measured
// with, but the guard cannot tell a list the server refuses from one it reads
// another way, and a setting after the place the guard stopped is a setting it
// did not read. A run that trusts its SQL is refused too: the refusal says the
// guard cannot read the statement, not that the statement does something the
// run has to allow.
func refuseUnreadableSettingList(tokens []lexer.Token) error {
	tokens = sqlTokens(tokens)
	for _, start := range settingListStarts(tokens) {
		_, end, ok := settingList(tokens, start.first)
		if !ok || endsSettingList(tokens, end) {
			continue
		}
		return &replay.Refusal{
			Dialect:   platform.ClickHouse,
			Operation: fmt.Sprintf("a %s list that ends at %q", start.opening, tokens[end].Value),
			Reason: "the guard reads a list as names, each with an optional = and a literal value, and a " +
				"list it cannot read to its end can hold a setting it does not see",
			Remedy: "write each setting as name = value with a literal value, and quote a column or a " +
				"table called settings in backticks",
		}
	}
	return nil
}
