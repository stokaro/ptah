package clickhousereplay

import (
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// A query parameter is a placeholder, {name:Type}, that the server fills in
// after it parses a statement and before it runs it, from a value the session
// holds since `SET param_name = '...'` or, on 26.11, from the statement's own
// `SETTINGS param_name = '...'`. formatQuery prints the placeholder as
// written, so neither the guard nor the server's printed reading sees the
// value: `TRUNCATE TABLE {d:Identifier}.{t:Identifier}` reads as a statement
// with no database, and the server truncates the table the session's values
// name, in any database. Measured on 26.11 and 24.10, after
// `SET param_d = 'victim'`, the replay truncated victim.prod on 26.11 and
// dropped it on 24.10.
//
// So the replay refuses both halves, on every run: a SET that gives the
// session a parameter, and a statement that holds a placeholder, wherever its
// value comes from. Either closes the hole alone. The one place a placeholder
// stays is the query of a plain view, which the server stores with the
// placeholder in it and fills in when the view is read, with the reader's
// values: measured on both lines, `CREATE VIEW v AS SELECT x FROM
// {d:Identifier}.prod` is stored as written, with the session's param_d set
// or not.
//
// The rows of an INSERT are not read for placeholders ([sqlTokens]):
// there the server reads `{` with the input format, as a map in VALUES or an
// object in JSONEachRow. A placeholder in the rows fills a value, not a name,
// and only from the session's SET param_, which the replay refuses. Measured
// on both lines through the driver: `INSERT INTO p VALUES ({x:UInt64})` is
// refused with code 456 without that SET, and with the statement's own
// SETTINGS param_x as well.

// refuseQueryParameterSet refuses a SET whose assignments give the session a
// query parameter: a name that begins with param_, in any case and however it
// is quoted, among any number of assignments. The server takes only the lower
// case prefix and refuses PARAM_x as an unknown setting; the guard refuses
// both, since neither has a use in a replay.
func refuseQueryParameterSet(tokens []lexer.Token) error {
	if !clickHouseKeywordSequenceAt(tokens, 0, "SET") {
		return nil
	}
	expectName := true
	depth := 0
	for index := 1; index < len(tokens); index++ {
		switch {
		case tokens[index].MatchOperatorValue("("):
			depth++
		case tokens[index].MatchOperatorValue(")"):
			depth = max(depth-1, 0)
		case depth == 0 && tokens[index].MatchOperatorValue(","):
			expectName = true
		case depth == 0 && expectName:
			if strings.HasPrefix(strings.ToLower(tokenText(tokens[index])), "param_") {
				return queryParameterRefusal("query parameter SET",
					"the server puts the value into each later statement's {name:Type} placeholder after "+
						"the guard reads it, so a later statement acts on what the value names")
			}
			expectName = false
		}
	}
	return nil
}

// placeholderReason says why a statement that holds a placeholder is
// refused, wherever the placeholder stands: in the statement's SQL, or as the
// value of a setting ([readSettingAssignment]).
const placeholderReason = "the server fills in the {name:Type} placeholder after it parses the statement, from " +
	"values the session or the statement's SETTINGS hold, so neither the guard nor formatQuery reads what the " +
	"statement acts on"

// refuseQueryParameter refuses a statement that holds a query parameter
// placeholder ([placeholderAt]) outside the query of a plain view and the rows
// of an INSERT.
func refuseQueryParameter(tokens []lexer.Token) error {
	stored := plainViewQueryStart(tokens)
	sql := sqlTokens(tokens)
	for index := range sql {
		if placeholderAt(sql, index) && (stored < 0 || index < stored) {
			return queryParameterRefusal("query parameter", placeholderReason)
		}
	}
	return nil
}

// placeholderAt reports a { at index that opens a placeholder: a name, quoted
// or not, and a colon after it. ClickHouse's parser reads `{` in a statement
// only as the opening of a placeholder. Measured on both lines over HTTP,
// `{a:UInt8}` and `{ a : UInt8 }` are placeholders (code 456 with no value),
// and so is `{a:b}` (456 on 24.10, an unknown type on 26.11). A Map literal,
// `{'a': 1}`, is a syntax error that expects a substitution name (code 62),
// in a SELECT, a DEFAULT and an ALTER UPDATE alike, and so are `{}` and `{a}`,
// so the server refuses them without the guard. `{a: 1}`, and `{a:UInt8}`
// with the name in backticks, are syntax errors as well, but they hold a name
// and a colon, and the guard reads them as placeholders and refuses them,
// failing closed.
func placeholderAt(tokens []lexer.Token, index int) bool {
	return tokens[index].MatchOperatorValue("{") && index+2 < len(tokens) &&
		isNameToken(tokens[index+1]) && tokens[index+2].MatchOperatorValue(":")
}

// queryParameterRefusal refuses operation for reason, with the remedy both
// refusals share.
func queryParameterRefusal(operation, reason string) error {
	return &replay.Refusal{
		Dialect:   platform.ClickHouse,
		Operation: operation,
		Reason:    reason,
		Remedy:    "write the names and values into the statement in place of the placeholders",
	}
}

// plainViewQueryStart is the index of the first token of the query a plain
// view stores, CREATE or REPLACE VIEW name ... AS query, or -1 for any other
// statement. A materialized, live or window view, which the server runs as it
// creates it, names its kind with a word before VIEW, and that word is the
// kind [replay.StatementObjectKindIndex] finds.
func plainViewQueryStart(tokens []lexer.Token) int {
	if len(tokens) == 0 || !isClickHouseCreateVerb(replay.NormalizedIdentifier(tokens[0])) {
		return -1
	}
	kindIndex := replay.StatementObjectKindIndex(tokens)
	if kindIndex == replay.MutationTargetNotFound || replay.NormalizedIdentifier(tokens[kindIndex]) != "VIEW" {
		return -1
	}
	nameIndex := replay.ObjectNameIndex(tokens, kindIndex)
	_, afterName := replay.QualifiedIdentifierAt(tokens, nameIndex)
	if afterName <= nameIndex {
		return -1
	}
	depth := 0
	for index := afterName; index < len(tokens); index++ {
		switch {
		case tokens[index].MatchOperatorValue("("):
			depth++
		case tokens[index].MatchOperatorValue(")"):
			depth = max(depth-1, 0)
		case depth == 0 && clickHouseKeywordSequenceAt(tokens, index, "AS"):
			return index + 1
		}
	}
	return -1
}
