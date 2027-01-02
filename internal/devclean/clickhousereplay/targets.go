package clickhousereplay

import (
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// The shared reader of write targets ([replay.MutationTargets]) reads the
// first name of a DROP list, takes IF for the name after TRUNCATE ... IF
// EXISTS and reads no target of REPLACE TABLE, so ClickHouse's forms are read
// here.

// clickHouseTargets returns the names a statement writes to, or a CHECK reads,
// each as its parts, as the server reads them. For a DROP, TRUNCATE, REPLACE,
// RENAME, EXCHANGE or CHECK it reports false where it cannot read every one of
// them, and the caller refuses the statement ([unreadTargetRefusal]). The
// other statements are read by the shared reader.
func clickHouseTargets(tokens []lexer.Token) ([][]string, bool) {
	if len(tokens) == 0 {
		return nil, true
	}
	switch replay.Keyword(tokens, 0) {
	case "DROP":
		return dropTargets(tokens)
	case "TRUNCATE":
		return truncateTargets(tokens)
	case "REPLACE":
		return replaceTargets(tokens)
	case "RENAME":
		return renameTargets(tokens)
	case "EXCHANGE":
		return exchangeTargets(tokens)
	case "CHECK":
		return checkTargets(tokens)
	default:
		return replay.MutationTargets(tokens), true
	}
}

// unreadTargetRefusal refuses a statement that begins with verb and names a
// target in a form the guard cannot read.
func unreadTargetRefusal(verb string) error {
	return &replay.Refusal{
		Dialect:   platform.ClickHouse,
		Operation: verb + " with a target the guard cannot read",
		Reason: "the guard reads each name the statement acts on, to keep it in the dev database, " +
			"and cannot read this one",
		Remedy:      "write each name as table or database.table, after IF EXISTS or IF EMPTY, separated by commas",
		TrustRemedy: ", or replay on a run that trusts its SQL",
	}
}

// dropTargets reads a DROP of a table, a view or a dictionary, each of which
// takes a list, and the table a DROP INDEX is on. A DROP of another object,
// which the guard refuses as a server object, reads as unreadable.
func dropTargets(tokens []lexer.Token) ([][]string, bool) {
	index := 1
	for lexer.KeywordsAt(tokens, index, "TEMPORARY") || lexer.KeywordsAt(tokens, index, "HYPOTHETICAL") {
		index++
	}
	switch {
	case lexer.KeywordsAt(tokens, index, "TABLE"), lexer.KeywordsAt(tokens, index, "VIEW"), lexer.KeywordsAt(tokens, index, "DICTIONARY"):
		return nameList(tokens, skipIfClauses(tokens, index+1))
	case lexer.KeywordsAt(tokens, index, "INDEX"):
		_, next := replay.QualifiedIdentifierAt(tokens, skipIfClauses(tokens, index+1))
		if !lexer.KeywordsAt(tokens, next, "ON") {
			return nil, false
		}
		return nameList(tokens, next+1)
	}
	return nil, false
}

// truncateTargets reads the table of a TRUNCATE. A TRUNCATE of a database, or
// of all its tables, reads as no name: [rejectClickHouseGlobalMutation]
// refuses it on a run that does not trust its SQL.
func truncateTargets(tokens []lexer.Token) ([][]string, bool) {
	index := 1
	if lexer.KeywordsAt(tokens, index, "TEMPORARY") {
		index++
	}
	switch {
	case lexer.KeywordsAt(tokens, index, "DATABASE"), lexer.KeywordsAt(tokens, index, "ALL"), lexer.KeywordsAt(tokens, index, "TABLES"):
		return nil, true
	case lexer.KeywordsAt(tokens, index, "TABLE"), lexer.KeywordsAt(tokens, index, "VIEW"), lexer.KeywordsAt(tokens, index, "DICTIONARY"):
		index++
	}
	return nameList(tokens, skipIfClauses(tokens, index))
}

// replaceTargets reads the table or dictionary a REPLACE [TEMPORARY] TABLE or
// REPLACE DICTIONARY replaces.
func replaceTargets(tokens []lexer.Token) ([][]string, bool) {
	index := 1
	if lexer.KeywordsAt(tokens, index, "TEMPORARY") {
		index++
	}
	if !lexer.KeywordsAt(tokens, index, "TABLE") && !lexer.KeywordsAt(tokens, index, "DICTIONARY") {
		return nil, false
	}
	name, next := targetName(tokens, skipIfClauses(tokens, index+1))
	if next == 0 {
		return nil, false
	}
	return [][]string{name}, true
}

// renameTargets reads both names of every pair of a RENAME. IF EXISTS may
// stand before any source.
func renameTargets(tokens []lexer.Token) ([][]string, bool) {
	index := 1
	if lexer.KeywordsAt(tokens, index, "TABLE") || lexer.KeywordsAt(tokens, index, "DICTIONARY") ||
		lexer.KeywordsAt(tokens, index, "DATABASE") {
		index++
	}
	return namePairs(tokens, index, "TO")
}

// exchangeTargets reads both names of every pair of an EXCHANGE TABLES or
// EXCHANGE DICTIONARIES.
func exchangeTargets(tokens []lexer.Token) ([][]string, bool) {
	if !lexer.KeywordsAt(tokens, 1, "TABLES") && !lexer.KeywordsAt(tokens, 1, "DICTIONARIES") {
		return nil, false
	}
	return namePairs(tokens, 2, "AND")
}

// checkTargets reads what a CHECK reads: the table of CHECK TABLE, the
// database of CHECK DATABASE and every table of CHECK ALL TABLES. A CHECK
// GRANT reads no table.
func checkTargets(tokens []lexer.Token) ([][]string, bool) {
	switch {
	case lexer.KeywordsAt(tokens, 1, "GRANT"):
		return nil, true
	case lexer.KeywordsAt(tokens, 1, "ALL", "TABLES"):
		return [][]string{{"*", "*"}}, true
	case lexer.KeywordsAt(tokens, 1, "TABLE"), lexer.KeywordsAt(tokens, 1, "DATABASE"):
		name, next := targetName(tokens, 2)
		if next == 0 {
			return nil, false
		}
		if lexer.KeywordsAt(tokens, 1, "DATABASE") {
			name = append(name, "*")
		}
		return [][]string{name}, true
	}
	return nil, false
}

// namePairs reads a comma-separated list of name pairs joined by the keyword
// separator, and reports false unless the statement ends after it or goes on
// with a clause that may follow the names ([endsNames]).
func namePairs(tokens []lexer.Token, index int, separator string) ([][]string, bool) {
	var targets [][]string
	for {
		left, next := targetName(tokens, skipIfClauses(tokens, index))
		if next == 0 || !lexer.KeywordsAt(tokens, next, separator) {
			return nil, false
		}
		right, next := targetName(tokens, next+1)
		if next == 0 {
			return nil, false
		}
		targets = append(targets, left, right)
		if next >= len(tokens) || !tokens[next].MatchOperatorValue(",") {
			return targets, endsNames(tokens, next)
		}
		index = next + 1
	}
}

// nameList reads a comma-separated list of names, each with the UUID clause a
// DROP or a TRUNCATE may follow it with, and reports false unless the
// statement ends after the list or goes on with a clause that may follow the
// names ([endsNames]).
func nameList(tokens []lexer.Token, index int) ([][]string, bool) {
	var targets [][]string
	for {
		name, next := targetName(tokens, index)
		if next == 0 {
			return nil, false
		}
		if lexer.KeywordsAt(tokens, next, "UUID") && next+1 < len(tokens) && tokens[next+1].Type == lexer.TokenString {
			next += 2
		}
		targets = append(targets, name)
		if next >= len(tokens) || !tokens[next].MatchOperatorValue(",") {
			return targets, endsNames(tokens, next)
		}
		index = next + 1
	}
}

// targetName reads the name at index as its parts, each as the server reads it
// ([tokenText]), and returns the index after it, or 0 where index begins no
// name.
func targetName(tokens []lexer.Token, index int) ([]string, int) {
	parts, next := replay.QualifiedIdentifierAt(tokens, index)
	if len(parts) == 0 {
		return nil, 0
	}
	read := make([]string, 0, len(parts))
	for _, token := range tokens[index:next] {
		if !token.MatchOperatorValue(".") {
			read = append(read, tokenText(token))
		}
	}
	if len(read) != len(parts) {
		// A part left out between two dots keeps its place as written.
		return parts, next
	}
	return read, next
}

// skipIfClauses returns the index after the IF EXISTS and IF EMPTY clauses at
// index. A table called if stays a name, since neither word follows it.
func skipIfClauses(tokens []lexer.Token, index int) int {
	for lexer.KeywordsAt(tokens, index, "IF", "EXISTS") ||
		lexer.KeywordsAt(tokens, index, "IF", "EMPTY") {
		index += 2
	}
	return index
}

// endsNames reports the end of the statement, or a clause that may follow the
// names of a DROP, TRUNCATE, RENAME or EXCHANGE.
func endsNames(tokens []lexer.Token, index int) bool {
	return index >= len(tokens) ||
		lexer.KeywordsAt(tokens, index, "ON", "CLUSTER") ||
		lexer.KeywordsAt(tokens, index, "SYNC") ||
		lexer.KeywordsAt(tokens, index, "NO", "DELAY") ||
		lexer.KeywordsAt(tokens, index, "SETTINGS") ||
		lexer.KeywordsAt(tokens, index, "FORMAT") ||
		lexer.KeywordsAt(tokens, index, "INTO", "OUTFILE")
}

// rejectClickHouseCrossDatabaseTargets refuses a statement that writes to a
// database other than database, or whose targets the guard cannot read.
func rejectClickHouseCrossDatabaseTargets(database string, tokens []lexer.Token) error {
	if strings.TrimSpace(database) == "" {
		return replay.Refuse(platform.ClickHouse, "qualified target without a configured database")
	}
	targets, readable := clickHouseTargets(tokens)
	if !readable {
		return unreadTargetRefusal(replay.NormalizedIdentifier(tokens[0]))
	}
	for _, target := range targets {
		if err := rejectClickHouseCrossDatabaseTarget(database, target); err != nil {
			return err
		}
	}
	return nil
}
