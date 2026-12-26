package clickhousereplay

import (
	"slices"
	"strings"

	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// tablePosition is how a token begins a table expression; see
// [tablePositions].
type tablePosition int

const (
	// notATable is a token that begins no table expression.
	notATable tablePosition = iota
	// tableExpression is a token where a table, a table function or a
	// subquery stands.
	tableExpression
	// membershipOperand is the token after IN, where the server reads a name
	// as a table and a call as a function.
	membershipOperand
)

// tablePositions returns, for each index of tokens, whether a table
// expression begins there, as the server reads the statement:
//
//   - after FROM, unless the FROM is part of the syntax of extract, substring,
//     trim or overlay or of IS DISTINCT FROM, and after each top-level comma
//     of a FROM list, which joins another table;
//   - after JOIN, but not after ARRAY JOIN, whose list is expressions;
//   - after TABLE, unless TABLE names the statement's own object
//     ([tableNamesTheObject]); so DESCRIBE TABLE url(...) is a call;
//   - after DESCRIBE or DESC at the start of the statement;
//   - after an AS outside parentheses past the name of a table CREATE creates,
//     which takes the structure and the storage of what follows, and with
//     CLONE its rows;
//   - after the ELSE of viewIfPermitted, and as the first argument of loop;
//   - after IN, as a [membershipOperand], unless the IN belongs to position.
//
// The list fails closed where the grammar is unsure: a comma after a join's
// ON or USING clause is read as another table, which reads more positions than
// the server does, never fewer.
func tablePositions(tokens []lexer.Token) []tablePosition {
	positions := make([]tablePosition, len(tokens))
	mark := func(index int, position tablePosition) {
		if index < len(tokens) {
			positions[index] = position
		}
	}
	read := tableReading{tokens: tokens, enclosing: enclosingGroups(tokens)}
	read.created, read.createsTable = readCreatedObject(tokens)
	if read.createsTable {
		read.query = sourceQueryStart(tokens, read.enclosing, read.created.afterName)
	}
	for index := range tokens {
		switch {
		case read.tableFrom(index):
			mark(index+1, tableExpression)
			for _, comma := range fromListCommas(tokens, index) {
				mark(comma+1, tableExpression)
			}
		case read.precedesATable(index):
			mark(index+1, tableExpression)
		case keywordAt(tokens, index, "IN") && !inFunctionSyntax(tokens, read.enclosing[index], "position"):
			mark(index+1, membershipOperand)
		}
	}
	return positions
}

// tableReading is what [tablePositions] reads a statement with: its
// tokens, the group each token is in, and the table it creates, if any.
type tableReading struct {
	tokens       []lexer.Token
	enclosing    []int
	created      createdObject
	createsTable bool
	// query is the index where the query of the created table begins, or
	// len(tokens); see [sourceQueryStart].
	query int
}

// tableFrom reports a FROM at index that begins a table list, rather than one
// that is part of the syntax of extract, substring, trim or overlay or of IS
// DISTINCT FROM.
func (r tableReading) tableFrom(index int) bool {
	return keywordAt(r.tokens, index, "FROM") && !keywordAt(r.tokens, index-1, "DISTINCT") &&
		!inFunctionSyntax(r.tokens, r.enclosing[index], "extract", "substring", "trim", "overlay")
}

// precedesATable reports a token after which a table expression begins, other
// than FROM and IN: JOIN but not ARRAY JOIN, TABLE where it does not name the
// statement's own object, DESCRIBE or DESC at the start, an AS of a CREATE
// TABLE ([tableReading.sourceAs]), the ELSE of viewIfPermitted and the
// parenthesis of loop.
func (r tableReading) precedesATable(index int) bool {
	tokens := r.tokens
	switch {
	case keywordAt(tokens, index, "JOIN"):
		return !keywordAt(tokens, index-1, "ARRAY")
	case keywordAt(tokens, index, "TABLE"):
		return !tableNamesTheObject(tokens, index)
	case keywordAt(tokens, index, "DESCRIBE"), keywordAt(tokens, index, "DESC"):
		return index == 0 && !keywordAt(tokens, index+1, "TABLE")
	case keywordAt(tokens, index, "AS"):
		return r.sourceAs(index)
	case keywordAt(tokens, index, "ELSE"):
		return inFunctionSyntax(tokens, r.enclosing[index], "viewifpermitted")
	case tokens[index].MatchOperatorValue("("):
		return index > 0 && isNameToken(tokens[index-1]) && strings.EqualFold(tokenText(tokens[index-1]), "loop")
	default:
		return false
	}
}

// sourceAs reports an AS at index that may take another table as the source of
// the table a statement creates: an AS outside parentheses past its name and
// before its query. UUID, ON CLUSTER, CLONE, EMPTY, the engine and its
// clauses, COMMENT and SETTINGS may stand between the name and it.
func (r tableReading) sourceAs(index int) bool {
	return r.createsTable && r.created.kind == "TABLE" && index >= r.created.afterName && index < r.query &&
		r.enclosing[index] == -1
}

// sourceQueryStart is the index of the first AS outside parentheses from start
// on that begins the query of a created table or view, AS SELECT, AS WITH, AS FROM or AS
// (SELECT ...), or len(tokens). A qualified name after AS, such as with.t, is
// a table.
func sourceQueryStart(tokens []lexer.Token, enclosing []int, start int) int {
	for index := max(start, 0); index+1 < len(tokens); index++ {
		if enclosing[index] != -1 || !keywordAt(tokens, index, "AS") {
			continue
		}
		next := index + 1
		if tokens[next].MatchOperatorValue("(") {
			return index
		}
		query := keywordAt(tokens, next, "SELECT") || keywordAt(tokens, next, "WITH") || keywordAt(tokens, next, "FROM")
		if query && (next+1 >= len(tokens) || !tokens[next+1].MatchOperatorValue(".")) {
			return index
		}
	}
	return len(tokens)
}

// keywordAt reports the bare word value at index, in any letter case.
func keywordAt(tokens []lexer.Token, index int, value string) bool {
	return clickHouseKeywordSequenceAt(tokens, index, value)
}

// enclosingGroups returns, for each index of tokens, the index of the
// parenthesis that opens the innermost group holding it, or -1 outside every
// group.
func enclosingGroups(tokens []lexer.Token) []int {
	enclosing := make([]int, len(tokens))
	var open []int
	for index, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			enclosing[index] = innermost(open)
			open = append(open, index)
		case token.MatchOperatorValue(")"):
			if len(open) > 0 {
				open = open[:len(open)-1]
			}
			enclosing[index] = innermost(open)
		default:
			enclosing[index] = innermost(open)
		}
	}
	return enclosing
}

// innermost is the last index of open, or -1 when open is empty.
func innermost(open []int) int {
	if len(open) == 0 {
		return -1
	}
	return open[len(open)-1]
}

// inFunctionSyntax reports a group opened at open by a call of one of names,
// lower case: the FROM of extract(YEAR FROM d) and the IN of position(a IN b)
// belong to the function, not to a query.
func inFunctionSyntax(tokens []lexer.Token, open int, names ...string) bool {
	if open < 1 || !isNameToken(tokens[open-1]) {
		return false
	}
	return slices.Contains(names, strings.ToLower(tokenText(tokens[open-1])))
}

// tableNamesTheObject reports a TABLE at index after which the name is the
// statement's own object: the object kind of a statement other than DESCRIBE,
// as in CREATE, ALTER or DROP TABLE, and the TABLE of INSERT INTO TABLE and of
// MOVE PARTITION TO TABLE. Measured on 26.11 and 24.10, only DESCRIBE and DESC
// take a table function there; EXISTS, SHOW CREATE, CHECK, OPTIMIZE,
// TRUNCATE and DROP TABLE url(...) are syntax errors (code 62). ALTER has to
// be on the list: 26.11 prints ALTER TABLE t (ADD COLUMN ...), with ( after
// the table's name.
func tableNamesTheObject(tokens []lexer.Token, index int) bool {
	if keywordAt(tokens, index-1, "INTO") || keywordAt(tokens, index-1, "TO") {
		return true
	}
	if keywordAt(tokens, 0, "DESCRIBE") || keywordAt(tokens, 0, "DESC") {
		return false
	}
	return replay.StatementObjectKindIndex(tokens) == index
}

// fromListEnd are the words that end the table list of a FROM at its own
// depth.
var fromListEnd = map[string]bool{
	"WHERE": true, "PREWHERE": true, "GROUP": true, "ORDER": true, "HAVING": true, "LIMIT": true,
	"OFFSET": true, "SETTINGS": true, "FORMAT": true, "UNION": true, "INTERSECT": true, "EXCEPT": true,
	"WINDOW": true, "QUALIFY": true, "SELECT": true, "INTO": true,
}

// fromListCommas returns the indexes of the commas that separate the tables
// of the FROM at from: the commas at the FROM's own depth, up to a word that
// ends the list or the parenthesis that closes the group the FROM is in. The
// commas of an ARRAY JOIN list separate expressions and are left out.
func fromListCommas(tokens []lexer.Token, from int) []int {
	var commas []int
	depth := 0
	arrayJoin := false
	for index := from + 1; index < len(tokens); index++ {
		token := tokens[index]
		switch {
		case token.MatchOperatorValue("("), token.MatchOperatorValue("["):
			depth++
		case token.MatchOperatorValue(")"), token.MatchOperatorValue("]"):
			if depth == 0 {
				return commas
			}
			depth--
		case depth > 0:
		case token.Type == lexer.TokenIdentifier && fromListEnd[strings.ToUpper(token.Value)] && keywordAt(tokens, index, strings.ToUpper(token.Value)):
			return commas
		case keywordAt(tokens, index, "JOIN"):
			arrayJoin = keywordAt(tokens, index-1, "ARRAY")
		case token.MatchOperatorValue(",") && !arrayJoin:
			commas = append(commas, index)
		}
	}
	return commas
}
