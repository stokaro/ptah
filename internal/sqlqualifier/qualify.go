package sqlqualifier

import (
	"slices"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlreach"
)

// QualifiedViewBody writes database, quoted for dialect, in front of each
// relation a view body reads by a bare name, and keeps every other byte. A
// name the body binds with WITH, DUAL, a table function such as JSON_TABLE,
// and a relation that already names its database are kept as written. An
// empty database keeps the whole body.
//
// It is for a statement that runs with no database selected. MySQL and
// MariaDB resolve a bare relation in a view body when the view is created,
// against the database the session selected, and a session over a whole
// server selects none: CREATE VIEW app.v AS SELECT id FROM t is refused there
// with Error 1046 (No database selected), measured on MySQL 26.10 and MariaDB
// 12.3. Written as app.t, the body reads the table it reads when app is
// selected. A routine the body calls by a bare name is not recognized, since
// nothing in the text tells it from a built-in function; see
// [QualifiedRoutineCalls].
func QualifiedViewBody(body, dialect, database string) string {
	return QualifiedViewBodyWhere(body, dialect, database, nil)
}

// QualifiedViewBodyWhere is [QualifiedViewBody] for the bare relations for
// whose name qualifies reports true; a nil qualifies takes every one.
// qualifies receives the name as the body writes it, quotes included, so a
// caller can fold a bare name as its server does. PostgreSQL finds a relation
// in pg_catalog before the schema a search path names, and every relation
// there begins with pg_, so a caller qualifying along a path leaves such a
// name to the server.
func QualifiedViewBodyWhere(body, dialect, database string, qualifies func(name string) bool) string {
	if database == "" {
		return body
	}
	const head = "CREATE VIEW v AS "
	statement := head + body
	tokens := sqlreach.SignificantTokens(statement, sqlreach.DialectUsesBackslashEscapes(dialect), dialect)
	bare := bareRelations(tokens, len(head), dialect)
	if qualifies != nil {
		bare = slices.DeleteFunc(bare, func(position int) bool { return !qualifies(tokens[position].Value) })
	}
	return strings.TrimPrefix(qualify(statement, tokens, bare, sqlident.Quote(dialect, database)+"."), head)
}

// BareRelations returns, in the order the body writes them, the name of each
// relation a query body reads by a bare name, as [QualifiedViewBody] finds
// them. A body with none answers nil.
func BareRelations(body, dialect string) []string {
	const head = "CREATE VIEW v AS "
	statement := head + body
	tokens := sqlreach.SignificantTokens(statement, sqlreach.DialectUsesBackslashEscapes(dialect), dialect)
	var names []string
	for _, position := range bareRelations(tokens, len(head), dialect) {
		names = append(names, Name(tokens[position]))
	}
	return names
}

// UnreadViewSource returns the byte offset of the first source operand the
// scanner cannot resolve as a relation, a function or a parenthesized query.
func UnreadViewSource(body, dialect string) (int, bool) {
	tokens := sqlreach.SignificantTokens(body, sqlreach.DialectUsesBackslashEscapes(dialect), dialect)
	if scan := scanTableSources(tokens, 0, true); scan.unread >= 0 {
		return tokens[scan.unread].Start, true
	}
	return 0, false
}

// QualifiedRoutineBodyWhere is [QualifiedViewBodyWhere] for the body of a
// routine, which writes rows as well as reading them: the table an INSERT
// INTO, an UPSERT INTO, a MERGE INTO or an UPDATE names by a bare name is
// qualified too. CockroachDB binds both when it creates the routine.
func QualifiedRoutineBodyWhere(body, dialect, database string, qualifies func(name string) bool) string {
	if database == "" {
		return body
	}
	const head = "CREATE VIEW v AS "
	statement := head + body
	tokens := sqlreach.SignificantTokens(statement, sqlreach.DialectUsesBackslashEscapes(dialect), dialect)
	bare := routineRelations(tokens, len(head), dialect)
	if qualifies != nil {
		bare = slices.DeleteFunc(bare, func(position int) bool { return !qualifies(tokens[position].Value) })
	}
	return strings.TrimPrefix(qualify(statement, tokens, bare, sqlident.Quote(dialect, database)+"."), head)
}

// BareRoutineRelations is [BareRelations] for the body of a routine: it also
// answers the table an INSERT INTO, an UPSERT INTO, a MERGE INTO or an UPDATE
// names by a bare name, in the order the body writes them.
func BareRoutineRelations(body, dialect string) []string {
	const head = "CREATE VIEW v AS "
	statement := head + body
	tokens := sqlreach.SignificantTokens(statement, sqlreach.DialectUsesBackslashEscapes(dialect), dialect)
	var names []string
	for _, position := range routineRelations(tokens, len(head), dialect) {
		names = append(names, Name(tokens[position]))
	}
	return names
}

// routineRelations returns, in ascending order, the positions of the
// relations a routine body reads by a bare name at or after start, and of the
// tables it writes by one. A written table follows INTO after INSERT, UPSERT
// or MERGE, or follows UPDATE and an optional ONLY. The UPDATE of FOR UPDATE
// and of ON CONFLICT ... DO UPDATE names no table, nor does the INTO of a
// SELECT ... INTO, which names a variable of a PL/pgSQL body.
func routineRelations(tokens []lexer.Token, start int, dialect string) []int {
	bound := commonTableScopes(tokens, start, dialect)
	positions := bareRelations(tokens, start, dialect)
	for i, token := range tokens {
		if token.Start < start || i == 0 {
			continue
		}
		target := -1
		switch {
		case sqlreach.IsKeyword(token, "INTO") && (sqlreach.IsKeyword(tokens[i-1], "INSERT") ||
			sqlreach.IsKeyword(tokens[i-1], "UPSERT") || sqlreach.IsKeyword(tokens[i-1], "MERGE")):
			target = i + 1
		case sqlreach.IsKeyword(token, "UPDATE") && !sqlreach.IsKeyword(tokens[i-1], "FOR") && !sqlreach.IsKeyword(tokens[i-1], "DO"):
			target = i + 1
			if target < len(tokens) && sqlreach.IsKeyword(tokens[target], "ONLY") {
				target++
			}
		}
		if target > 0 && target < len(tokens) && isSchemaNameToken(tokens[target]) && bareRelation(tokens, target, bound, dialect) {
			positions = append(positions, target)
		}
	}
	slices.Sort(positions)
	return slices.Compact(positions)
}

// bareRelations returns the positions, in ascending order, of the relations
// tokens read by a bare name at or after start.
func bareRelations(tokens []lexer.Token, start int, dialect string) []int {
	bound := commonTableScopes(tokens, start, dialect)
	var bare []int
	for position := range QueryRelations(tokens) {
		if tokens[position].Start >= start && bareRelation(tokens, position, bound, dialect) {
			bare = append(bare, position)
		}
	}
	slices.Sort(bare)
	return bare
}

// QualifiedSequences writes database, quoted for dialect, in front of each
// sequence an expression reads by a bare name: the argument of NEXTVAL,
// LASTVAL and SETVAL, and the name after NEXT VALUE FOR and PREVIOUS VALUE
// FOR. Every other byte is kept, and an empty database keeps the whole
// expression.
//
// MariaDB resolves the sequence a column default reads when the table is
// created or altered, against the database the session selected: a session
// over a whole server selects none, and DEFAULT (NEXTVAL(s)) on a table of app
// is refused there with Error 1046 (No database selected), measured on MariaDB
// 12.3.
func QualifiedSequences(expression, dialect, database string) string {
	if database == "" {
		return expression
	}
	tokens := sqlreach.SignificantTokens(expression, sqlreach.DialectUsesBackslashEscapes(dialect), dialect)
	var bare []int
	for i, token := range tokens {
		sequence := -1
		switch {
		case isSequenceFunction(token) && i+2 < len(tokens) && tokens[i+1].MatchOperatorValue("("):
			sequence = i + 2
		case sqlreach.IsKeyword(token, "FOR") && i > 0 && sqlreach.IsKeyword(tokens[i-1], "VALUE") && i+1 < len(tokens):
			sequence = i + 1
		}
		if sequence >= 0 && isSchemaNameToken(tokens[sequence]) && !followedBy(tokens, sequence, ".") {
			bare = append(bare, sequence)
		}
	}
	return qualify(expression, tokens, bare, sqlident.Quote(dialect, database)+".")
}

// QualifiedRoutineCalls writes database, quoted for dialect, in front of each
// call a view body makes by a bare name for which routine reports true, and
// keeps every other byte. A call written with a database, a name inside a
// string or a comment, a name the body binds with WITH, and a derived table's
// alias are kept as written. An empty database keeps the whole body.
//
// It is the call half of [QualifiedViewBody], for the same statement: MySQL
// and MariaDB resolve a stored function a view body calls when the view is
// created, against the database the session selected, and a session over a
// whole server selects none. CREATE VIEW app.v AS SELECT f(1) is refused
// there, with Error 1046 (No database selected) on MySQL 26.10 and Error 1305
// (FUNCTION f does not exist) on MariaDB 12.3. Nothing in the text tells a
// stored function from a built-in one, so the caller says which names are
// routines of database.
func QualifiedRoutineCalls(body, dialect, database string, routine func(name string) bool) string {
	if database == "" || routine == nil {
		return body
	}
	const head = "CREATE VIEW v AS "
	statement := head + body
	tokens := sqlreach.SignificantTokens(statement, sqlreach.DialectUsesBackslashEscapes(dialect), dialect)
	bound := commonTableNames(tokens, len(head))
	var calls []int
	for position, token := range tokens {
		if token.Start < len(head) || !isSchemaNameToken(token) || !followedBy(tokens, position, "(") {
			continue
		}
		if position > 0 && namesNoCall(tokens[position-1]) {
			continue
		}
		name := Name(token)
		if !bound[strings.ToLower(name)] && routine(name) {
			calls = append(calls, position)
		}
	}
	return strings.TrimPrefix(qualify(statement, tokens, calls, sqlident.Quote(dialect, database)+"."), head)
}

// QualifiedPathNames writes a schema and a dot in front of each function an
// expression calls by a name of one part, and in front of each type it casts
// to by a name of one part: the type after ::, and the type after AS in
// CAST(... AS type). function answers the schema of a function and typ the
// schema of a type, each as the expression is to write it, and an empty
// answer or a nil callback keeps the name. Each callback receives the name as
// the expression writes it, quotes included. A name inside a string or a
// comment, or written with a schema, is kept.
//
// PostgreSQL binds the functions and the types of a column default, a check
// and an index expression when it creates them, along the session's search
// path, and keeps them rather than their names; the caller says which schema
// along the path holds each name.
func QualifiedPathNames(expression, dialect string, function, typ func(written string) string) string {
	tokens := sqlreach.SignificantTokens(expression, sqlreach.DialectUsesBackslashEscapes(dialect), dialect)
	inCast := innermostCast(tokens)
	var positions []int
	var schemas []string
	for i, token := range tokens {
		castType, call := pathNameUse(tokens, i, inCast[i])
		schema := ""
		switch {
		case castType && typ != nil:
			schema = typ(token.Value)
		case call && function != nil:
			schema = function(token.Value)
		}
		if schema != "" {
			positions, schemas = append(positions, i), append(schemas, schema)
		}
	}
	for k, position := range slices.Backward(positions) {
		start := tokens[position].Start
		expression = expression[:start] + schemas[k] + "." + expression[start:]
	}
	return expression
}

// pathNameUse is how an expression uses a name of one part at tokens[i]: as
// the type of a cast, after :: or after AS inside a CAST call, which inCast
// says it is in, or as the function a call names.
func pathNameUse(tokens []lexer.Token, i int, inCast bool) (castType, call bool) {
	if !isSchemaNameToken(tokens[i]) || (i > 0 && tokens[i-1].MatchOperatorValue(".")) || followedBy(tokens, i, ".") {
		return false, false
	}
	castType = i > 1 && tokens[i-1].MatchOperatorValue(":") && tokens[i-2].MatchOperatorValue(":") ||
		i > 0 && sqlreach.IsKeyword(tokens[i-1], "AS") && inCast
	call = !castType && followedBy(tokens, i, "(") && (i == 0 || !namesNoCall(tokens[i-1]))
	return castType, call
}

// innermostCast reports for each token whether the innermost parenthesis open
// at it is the one a CAST or a TRY_CAST call opens.
func innermostCast(tokens []lexer.Token) []bool {
	inCast := make([]bool, len(tokens))
	var open []bool
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			open = append(open, i > 0 && (sqlreach.IsKeyword(tokens[i-1], "CAST") || sqlreach.IsKeyword(tokens[i-1], "TRY_CAST")))
		case token.MatchOperatorValue(")"):
			open = open[:max(len(open)-1, 0)]
		}
		inCast[i] = len(open) > 0 && open[len(open)-1]
	}
	return inCast
}

// namesNoCall reports whether a name followed by a parenthesis is something
// other than a call when before is the token in front of it: a name after a
// dot is qualified already, and a name after AS or after the parenthesis that
// closes a derived table is the table's alias, whose parenthesis lists its
// columns. `FROM (SELECT 1) AS d (c)` written as `AS app.d (c)` is refused
// with Error 1064 on MySQL 26.10.
func namesNoCall(before lexer.Token) bool {
	return before.MatchOperatorValue(".") || before.MatchOperatorValue(")") || before.MatchIdentifierValue("AS")
}

// qualify writes prefix in front of the token at each of positions, which
// are in ascending order, and returns text.
func qualify(text string, tokens []lexer.Token, positions []int, prefix string) string {
	for _, position := range slices.Backward(positions) {
		start := tokens[position].Start
		text = text[:start] + prefix + text[start:]
	}
	return text
}

// bareRelation reports whether the relation at position is read by a bare
// name of the database: no dot on either side of it, no call parenthesis
// after it, not a name in bound, and not DUAL written unquoted, which names
// no table. A quoted `dual` names a table and is qualified.
func bareRelation(tokens []lexer.Token, position int, bound map[string][]tableNameScope, dialect string) bool {
	if position > 0 && tokens[position-1].MatchOperatorValue(".") {
		return false
	}
	if followedBy(tokens, position, ".") || followedBy(tokens, position, "(") {
		return false
	}
	token := tokens[position]
	name := Name(token)
	if slices.ContainsFunc(bound[commonTableName(dialect, token)], func(scope tableNameScope) bool {
		return scope.start <= position && position < scope.end
	}) {
		return false
	}
	return name != token.Value || !strings.EqualFold(name, "DUAL")
}

type tableNameScope struct{ start, end int }

var quotedCTENamesKeepCase = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.Comparison.QuotedNamesKeepCase
})

func commonTableName(dialect string, token lexer.Token) string {
	if quotedCTENamesKeepCase.Get(dialect) {
		return sqlident.PostgresName(token.Value)
	}
	return strings.ToLower(Name(token))
}

// commonTableScopes records where each WITH relation is visible. An ordinary
// CTE sees preceding siblings but not itself. RECURSIVE names are visible
// throughout the WITH body. A nested WITH ends at its enclosing query.
func commonTableScopes(tokens []lexer.Token, start int, dialect string) map[string][]tableNameScope {
	var names map[string][]tableNameScope
	for i, token := range tokens {
		if token.Start < start || !sqlreach.IsKeyword(token, "WITH") {
			continue
		}
		first := i + 1
		recursive := keywordAt(tokens, first, "RECURSIVE")
		if recursive {
			first++
		}
		for position := first; position < len(tokens) && isSchemaNameToken(tokens[position]); {
			close, ok := commonTableDefinition(tokens, position)
			if !ok {
				break
			}
			visible := close + 1
			if recursive {
				visible = first
			}
			name := commonTableName(dialect, tokens[position])
			if names == nil {
				names = make(map[string][]tableNameScope)
			}
			names[name] = append(names[name], tableNameScope{start: visible, end: queryEnd(tokens, close+1)})
			if !followedBy(tokens, close, ",") {
				break
			}
			position = close + 2
		}
	}
	return names
}

func commonTableDefinition(tokens []lexer.Token, name int) (int, bool) {
	next := name + 1
	if followedBy(tokens, name, "(") {
		next = closingParenthesis(tokens, next) + 1
	}
	if !keywordAt(tokens, next, "AS") {
		return 0, false
	}
	next++
	if keywordAt(tokens, next, "NOT") && keywordAt(tokens, next+1, "MATERIALIZED") {
		next++
	}
	if keywordAt(tokens, next, "MATERIALIZED") {
		next++
	}
	if next >= len(tokens) || !tokens[next].MatchOperatorValue("(") {
		return 0, false
	}
	close := closingParenthesis(tokens, next)
	return close, tokens[close].MatchOperatorValue(")")
}

func queryEnd(tokens []lexer.Token, start int) int {
	for i := start; i < len(tokens); i++ {
		if tokens[i].MatchOperatorValue(")") || tokens[i].Type == lexer.TokenSemicolon {
			return i
		}
		if tokens[i].MatchOperatorValue("(") {
			i = closingParenthesis(tokens, i)
		}
	}
	return len(tokens)
}

// commonTableNames answers the names a body binds with WITH, folded to lower
// case, read from tokens at or after start: a name followed by AS and an
// opening parenthesis, with a column list between them or none. A window
// named in a WINDOW clause has the same shape and is answered too; no
// relation is read by a window's name.
func commonTableNames(tokens []lexer.Token, start int) map[string]bool {
	names := make(map[string]bool)
	for i, token := range tokens {
		if token.Start < start || !isSchemaNameToken(token) {
			continue
		}
		next := i + 1
		if followedBy(tokens, i, "(") {
			next = closingParenthesis(tokens, i+1) + 1
		}
		if next+1 < len(tokens) && sqlreach.IsKeyword(tokens[next], "AS") && tokens[next+1].MatchOperatorValue("(") {
			names[strings.ToLower(Name(token))] = true
		}
	}
	return names
}

// closingParenthesis answers the index of the parenthesis that closes the
// one at open, or the last index when none does.
func closingParenthesis(tokens []lexer.Token, open int) int {
	depth := 0
	for i := open; i < len(tokens); i++ {
		switch {
		case tokens[i].MatchOperatorValue("("):
			depth++
		case tokens[i].MatchOperatorValue(")"):
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return len(tokens) - 1
}

// followedBy reports whether the token after position is the operator op.
func followedBy(tokens []lexer.Token, position int, op string) bool {
	return position+1 < len(tokens) && tokens[position+1].MatchOperatorValue(op)
}
