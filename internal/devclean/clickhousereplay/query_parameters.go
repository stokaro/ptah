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

// refuseQueryParameter refuses a statement that holds a query parameter
// placeholder outside the query of a plain view. ClickHouse reads `{` only as
// the opening of a placeholder: measured on both lines, `SELECT {'a': 1}` is
// a syntax error that expects a substitution name.
func refuseQueryParameter(tokens []lexer.Token) error {
	stored := plainViewQueryStart(tokens)
	for index, token := range tokens {
		if token.MatchOperatorValue("{") && (stored < 0 || index < stored) {
			return queryParameterRefusal("query parameter",
				"the server fills in the {name:Type} placeholder after it parses the statement, from "+
					"values the session or the statement's SETTINGS hold, so neither the guard nor "+
					"formatQuery reads what the statement acts on")
		}
	}
	return nil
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
// statement, a materialized, live or window view among them, which the server
// runs as it creates them.
func plainViewQueryStart(tokens []lexer.Token) int {
	if len(tokens) == 0 || !isClickHouseCreateVerb(replay.NormalizedIdentifier(tokens[0])) {
		return -1
	}
	kindIndex := replay.StatementObjectKindIndex(tokens)
	if kindIndex == replay.MutationTargetNotFound || replay.NormalizedIdentifier(tokens[kindIndex]) != "VIEW" ||
		kindIndex > 0 && isClickHouseTableLikeKind(replay.NormalizedIdentifier(tokens[kindIndex-1])) {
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
