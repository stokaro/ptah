package schemalineage

import (
	"strings"

	"ptah.run/internal/lexer"
	"ptah.run/internal/tableref"
)

// writeTargetRef is the table a statement writes and the columns it names.
//
// An empty Columns slice means the statement names the table alone, which is
// the whole table rather than an unknown column.
type writeTargetRef struct {
	statement string
	table     string
	columns   []string
	conflict  []string
}

// writes renders the target as the rows a caller reports.
func (t writeTargetRef) writes(routine, kind string) []RoutineWrite {
	rows := make([]RoutineWrite, 0, max(1, len(t.columns))+len(t.conflict))
	if len(t.columns) == 0 {
		rows = append(rows, RoutineWrite{Table: t.table, ByRoutine: routine, Kind: kind, Statement: t.statement})
	}
	for _, column := range t.columns {
		rows = append(rows, RoutineWrite{
			Table: t.table, Column: column, ByRoutine: routine, Kind: kind, Statement: t.statement,
		})
	}
	for _, column := range t.conflict {
		rows = append(rows, RoutineWrite{Table: t.table, Column: column, ByRoutine: routine, Kind: kind, Statement: "update"})
	}
	return rows
}

// writeTarget reads the table and columns a writing statement names.
//
// It reports false for anything it cannot read rather than returning a partial
// target: a write attributed to the wrong table is worse than one reported as
// unresolved, which is the rule the view half already follows.
func writeTarget(leading string, tokens []lexer.Token) (writeTargetRef, bool) {
	switch leading {
	case "INSERT":
		return insertTarget(tokens)
	case "UPDATE":
		return updateTarget(tokens)
	case "DELETE":
		return deleteTarget(tokens)
	case "TRUNCATE":
		return truncateTarget(tokens)
	default:
		return writeTargetRef{}, false
	}
}

// targetName retains the qualifier for a read and a write of the same table.
func targetName(tokens []lexer.Token) (string, int, error) {
	name, n, err := qualifiedName(tokens)
	if err != nil {
		return "", 0, err
	}
	schema := ""
	if n >= 3 {
		schema = unquote(tokens[n-3].Value)
	}
	return tableref.Canonical(schema, name), n, nil
}

func insertTarget(tokens []lexer.Token) (writeTargetRef, bool) {
	if len(tokens) < 3 || !equalFold(tokens[1].Value, "INTO") {
		return writeTargetRef{}, false
	}
	table, next, err := targetName(tokens[2:])
	if err != nil {
		return writeTargetRef{}, false
	}
	target := writeTargetRef{statement: "insert", table: table}
	rest := tokens[2+next:]
	if len(rest) > 0 && rest[0].MatchIdentifierValue("as") {
		if len(rest) < 2 || rest[1].Type != lexer.TokenIdentifier {
			return writeTargetRef{}, false
		}
		rest = rest[2:]
	}
	if len(rest) == 0 {
		return writeTargetRef{}, false
	}
	if rest[0].Value == "(" {
		columns, ok := parenthesizedNames(rest)
		if !ok {
			return writeTargetRef{}, false
		}
		target.columns = columns
	}
	// A whole-table insert can still update specific columns on conflict.
	if update := conflictUpdate(rest); update != nil {
		columns, ok := assignedColumns(update)
		if !ok {
			return writeTargetRef{}, false
		}
		target.conflict = columns
	}
	return target, true
}

// conflictUpdate returns the assignments of an upsert. An UPDATE in a
// subquery or a quoted value is outside the conflict clause.
func conflictUpdate(tokens []lexer.Token) []lexer.Token {
	depth := 0
	for i, token := range tokens {
		depth = trackDepth(token, depth)
		if depth != 0 || !token.MatchIdentifierValue("on") || i+1 >= len(tokens) {
			continue
		}
		rest := tokens[i+1:]
		if rest[0].MatchIdentifierValue("conflict") {
			do := indexOfKeyword(rest, "DO")
			if do >= 0 && do+2 < len(rest) && rest[do+1].MatchIdentifierValue("update") && rest[do+2].MatchIdentifierValue("set") {
				return rest[do+3:]
			}
		}
		if len(rest) >= 3 && rest[0].MatchIdentifierValue("duplicate") && rest[1].MatchIdentifierValue("key") && rest[2].MatchIdentifierValue("update") {
			return rest[3:]
		}
	}
	return nil
}

// updateParts refuses multiple targets and FROM aliases. Resolving those
// requires binding each assignment to a relation in the join.
func updateParts(tokens []lexer.Token) (string, int, bool) {
	start := 1
	for start < len(tokens) && (tokens[start].MatchIdentifierValue("only") ||
		tokens[start].MatchIdentifierValue("ignore") || tokens[start].MatchIdentifierValue("low_priority")) {
		start++
	}
	table, n, err := targetName(tokens[start:])
	if err != nil {
		return "", 0, false
	}
	rest := tokens[start+n:]
	set := indexOfKeyword(rest, "SET")
	if set < 0 || indexOfKeyword(rest, "FROM") >= 0 {
		return "", 0, false
	}
	alias := rest[:set]
	if len(alias) > 0 && alias[0].MatchIdentifierValue("as") {
		alias = alias[1:]
	}
	if len(alias) > 1 || len(alias) == 1 && (alias[0].Type != lexer.TokenIdentifier || isJoinKeyword(alias[0])) {
		return "", 0, false
	}
	return table, start + n + set + 1, true
}

func updateTarget(tokens []lexer.Token) (writeTargetRef, bool) {
	table, offset, ok := updateParts(tokens)
	if !ok {
		return writeTargetRef{}, false
	}
	columns, ok := assignedColumns(tokens[offset:])
	return writeTargetRef{statement: "update", table: table, columns: columns}, ok
}

func deleteTarget(tokens []lexer.Token) (writeTargetRef, bool) {
	if len(tokens) < 3 || !equalFold(tokens[1].Value, "FROM") {
		return writeTargetRef{}, false
	}
	rest := tokens[2:]
	if rest[0].MatchIdentifierValue("only") {
		rest = rest[1:]
	}
	table, next, err := targetName(rest)
	if err != nil || hasMoreNames(rest[next:]) || indexOfKeyword(rest[next:], "JOIN") >= 0 || indexOfKeyword(rest[next:], "USING") >= 0 {
		return writeTargetRef{}, false
	}
	return writeTargetRef{statement: "delete", table: table}, true
}

// truncateTarget reads `TRUNCATE [TABLE] table`, for one table only.
//
// TRUNCATE accepts a list, and a list is refused rather than half-read: the
// second name would be silently dropped, which is a table reported as untouched
// while the statement empties it.
func truncateTarget(tokens []lexer.Token) (writeTargetRef, bool) {
	rest := tokens[1:]
	if len(rest) > 0 && equalFold(rest[0].Value, "TABLE") {
		rest = rest[1:]
	}
	if len(rest) == 0 {
		return writeTargetRef{}, false
	}
	table, next, err := targetName(rest)
	if err != nil {
		return writeTargetRef{}, false
	}
	if hasMoreNames(rest[next:]) {
		return writeTargetRef{}, false
	}
	return writeTargetRef{statement: "truncate", table: table}, true
}

// hasMoreNames reports whether a comma follows, which means a name list.
func hasMoreNames(tokens []lexer.Token) bool {
	return len(tokens) > 0 && tokens[0].Value == ","
}

// parenthesizedNames reads `( a, b, c )` starting at the opening parenthesis.
func parenthesizedNames(tokens []lexer.Token) ([]string, bool) {
	var names []string
	expectName := true
	for index := 1; index < len(tokens); index++ {
		token := tokens[index]
		if token.Value == ")" {
			return names, !expectName
		}
		if token.Value == "," {
			expectName = true
			continue
		}
		if !expectName || token.Type != lexer.TokenIdentifier {
			return nil, false
		}
		names = append(names, unquote(token.Value))
		expectName = false
	}
	return nil, false
}

// assignedColumns reads the column names a SET clause assigns to.
//
// The parenthesized form, `SET (a, b) = (...)`, is refused: reading its names
// as ordinary columns would work, and reading the right-hand tuple as more of
// them would not, so the whole statement goes unresolved instead.
func assignedColumns(tokens []lexer.Token) ([]string, bool) {
	positions := assignedColumnPositions(tokens)
	names := make([]string, 0, len(positions))
	for _, index := range positions {
		names = append(names, unquote(tokens[index].Value))
	}
	return names, len(names) != 0
}

// assignedColumnPositions identifies the final name of each SET target.
// A read skips the target in SET t.c = t.c + 1 and keeps the second c.
func assignedColumnPositions(tokens []lexer.Token) []int {
	var positions []int
	depth := 0
	expectName := true
	for i, token := range tokens {
		if depth == 0 && expectName {
			_, consumed, err := qualifiedName(tokens[i:])
			if err != nil {
				return nil
			}
			positions = append(positions, i+consumed-1)
			expectName = false
		}
		depth = trackDepth(token, depth)
		if endsSetClause(token, depth) {
			break
		}
		if depth == 0 && token.Value == "," {
			expectName = true
		}
	}
	return positions
}

func trackDepth(token lexer.Token, depth int) int {
	if token.Value == "(" {
		return depth + 1
	}
	if token.Value == ")" {
		return depth - 1
	}
	return depth
}

// endsSetClause reports whether a top-level token ends the assignments.
func endsSetClause(token lexer.Token, depth int) bool {
	if depth != 0 || token.Type != lexer.TokenIdentifier {
		return false
	}
	switch strings.ToUpper(unquote(token.Value)) {
	case "WHERE", "FROM", "RETURNING":
		return true
	default:
		return false
	}
}

// indexOfKeyword finds a top-level keyword, ignoring one inside parentheses.
func indexOfKeyword(tokens []lexer.Token, keyword string) int {
	depth := 0
	for index, token := range tokens {
		depth = trackDepth(token, depth)
		if depth == 0 && token.Type == lexer.TokenIdentifier && equalFold(token.Value, keyword) {
			return index
		}
	}
	return -1
}

// equalFold compares a token's text with a keyword, ignoring quoting and case.
func equalFold(value, keyword string) bool {
	return strings.EqualFold(unquote(value), keyword)
}
