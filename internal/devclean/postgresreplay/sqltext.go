package postgresreplay

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlreach"
)

// This file judges the SQL a function runs from text it is handed
// ([sqlreach.RunsSQLText]). To the guard's reading of a statement such a text
// is one string, so measured on PostgreSQL 16.16 each of these created a role
// through dblink_exec with no trust:
//
//	SELECT query_to_xml('select dblink_exec(...)', true, false, '');
//	SELECT * FROM ts_stat('select dblink_exec(...)::tsvector');
//	SELECT * FROM crosstab('select dblink_exec(...), 1, 1') AS t(a text, b int);

// maxSQLTextDepth bounds how many texts inside one another the guard reads.
const maxSQLTextDepth = 8

// sqlTextRefusal is the refusal of the first function that runs SQL it is
// handed as text, called by a statement or by an argument of the function its
// CREATE TRIGGER runs, or nil. A text that is a string constant is judged by
// the rules the statement is judged by, under the same scope, so what trust
// never lifts stays refused inside it. A text the guard cannot read is refused
// unless the run trusts its SQL or owns the server, as a DO block is.
func (p protection) sqlTextRefusal(tokens []lexer.Token, scope replay.Scope) error {
	if err := p.sqlTextCallRefusal(tokens, scope); err != nil {
		return err
	}
	for _, argument := range triggerArguments(tokens) {
		scanned, ok := triggerArgumentTokens(argument)
		if !ok {
			continue
		}
		if err := p.sqlTextCallRefusal(scanned, scope); err != nil {
			return err
		}
	}
	return nil
}

// sqlTextCallRefusal is [protection.sqlTextRefusal] for the calls tokens
// writes.
func (p protection) sqlTextCallRefusal(tokens []lexer.Token, scope replay.Scope) error {
	if definesPostgresRoutine(tokens) || callsNoFunction(tokens) {
		return nil
	}
	for index := 0; index+1 < len(tokens); index++ {
		if !tokens[index+1].MatchOperatorValue("(") {
			continue
		}
		called := replay.NormalizedIdentifier(tokens[index])
		if !sqlreach.RunsSQLText(called) || namesObject(tokens, index) {
			continue
		}
		name := replay.IdentifierValue(tokens[index])
		texts, readable := sqlTexts(called, postgresCallArguments(tokens, index+1))
		for _, text := range texts {
			if err := p.textRefusal(text, scope); err != nil {
				return withinSQLText(name, err)
			}
		}
		if !readable && !scope.TrustedSQL && !scope.Server {
			return replay.RefuseWithRemedy(p.dialect,
				fmt.Sprintf("function %q, whose SQL text the guard cannot read,", name),
				"write its SQL as a string constant")
		}
	}
	return nil
}

// textRefusal is the refusal of the first statement of text, or nil.
func (p protection) textRefusal(text string, scope replay.Scope) error {
	if p.textDepth >= maxSQLTextDepth {
		return replay.Refuse(p.dialect, "SQL text nested too deeply to read")
	}
	for _, statement := range textStatements(text) {
		tokens, ok := decodedUnicodeIdentifiers(text, statement)
		if !ok {
			return replay.Refuse(p.dialect, `a U&"..." identifier whose escapes the guard cannot decode`)
		}
		inner := p
		inner.textDepth = p.textDepth + 1
		inner.unqualified, inner.through = new(string), new(string)
		source := text[statement[0].Start:statement[len(statement)-1].End]
		if err := inner.judge(source, tokens, scope); err != nil {
			return err
		}
		// A text can create a view or a rule that a later statement writes
		// through; see [relationGraph].
		p.graph.record(inner.scanning(), tokens)
	}
	return nil
}

// textStatements splits text into the tokens of each of its statements. The
// server runs every statement of a text some of these functions are handed,
// xpath_table's among them.
func textStatements(text string) [][]lexer.Token {
	lex := lexer.NewLexerWithOptions(text, lexerOptions())
	var statements [][]lexer.Token
	var current []lexer.Token
	for {
		token := lex.NextToken()
		switch token.Type {
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		case lexer.TokenSemicolon, lexer.TokenEOF:
			if len(current) > 0 {
				statements = append(statements, current)
				current = nil
			}
			if token.Type == lexer.TokenEOF {
				return statements
			}
		default:
			current = append(current, token)
		}
	}
}

// withinSQLText is err, a refusal of a statement in the SQL text the function
// name runs, said as such.
func withinSQLText(name string, err error) error {
	var refusal *replay.Refusal
	if !errors.As(err, &refusal) {
		return err
	}
	within := *refusal
	within.Operation = fmt.Sprintf("%s in the SQL that function %q runs", refusal.Operation, name)
	return &within
}

// callsNoFunction reports a statement that evaluates no expression, so a name
// followed by a parenthesis in it is a column list or the signature of the
// object it names, as in ANALYZE t (a) or DROP FUNCTION f(int), g(text).
func callsNoFunction(tokens []lexer.Token) bool {
	switch wordAt(tokens, 0) {
	case "ANALYSE", "ANALYZE", "COMMENT", "DROP", "GRANT", "REVOKE", "SECURITY", "VACUUM":
		return true
	}
	return false
}

// namesObject reports a name followed by a parenthesis that is not a call: the
// table, view or function a statement names, or the alias after AS or the
// common table expression in front of its column list. An alias written
// without AS reads as a call, and the guard refuses what it cannot read.
func namesObject(tokens []lexer.Token, index int) bool {
	start := index
	for start >= 2 && tokens[start-1].MatchOperatorValue(".") {
		start -= 2
	}
	switch wordAt(tokens, start-1) {
	// OF stands before the parent in PARTITION OF and the type in CREATE TABLE ... OF.
	case "AGGREGATE", "AS", "COPY", "EXISTS", "FUNCTION", "INTO", "OF", "ONLY", "PROCEDURE", "RECURSIVE",
		"REFERENCES", "ROUTINE", "TABLE", "TYPE", "VIEW", "WITH":
		return true
	case "ON":
		// Elsewhere ON begins an expression, as in a join's condition.
		return createsIndex(tokens)
	}
	return false
}

// sqlTexts returns the SQL a call of function with arguments runs from their
// text. readable is false when a text the function runs is no string
// constant; texts then holds the ones that are.
func sqlTexts(function string, arguments [][]lexer.Token) (texts []string, readable bool) {
	switch function {
	case "QUERY_TO_XML", "QUERY_TO_XMLSCHEMA", "QUERY_TO_XML_AND_XMLSCHEMA", "TS_STAT":
		return constantTexts(namedArgument(arguments, "QUERY"))
	case "TS_REWRITE":
		// ts_rewrite(query, target, substitute) runs no text.
		switch len(arguments) {
		case 2:
			return constantTexts(arguments[1])
		case 3:
			return nil, true
		}
	case "CROSSTAB":
		// The second argument is a query, or the number of columns.
		if len(arguments) == 2 && !isNumber(uncast(arguments[1])) {
			return constantTexts(arguments[0], arguments[1])
		}
		if len(arguments) == 1 || len(arguments) == 2 {
			return constantTexts(arguments[0])
		}
	case "CROSSTAB2", "CROSSTAB3", "CROSSTAB4":
		if len(arguments) == 1 {
			return constantTexts(arguments[0])
		}
	case "CONNECTBY":
		return connectByText(arguments)
	case "XPATH_TABLE":
		// xpath_table(key, document, relation, xpaths, criteria) runs
		// SELECT key, document FROM relation WHERE criteria.
		if len(arguments) == 5 {
			return composedText([]string{"SELECT ", ", ", " FROM ", " WHERE "},
				arguments[0], arguments[1], arguments[2], arguments[4])
		}
	}
	return nil, false
}

// connectByText is the query connectby(relation, key, parent[, order],
// start, depth[, delimiter]) builds from its arguments. It writes relation,
// key, parent and order into the query as they are, and quotes start.
func connectByText(arguments [][]lexer.Token) ([]string, bool) {
	ordered := len(arguments) == 7 || len(arguments) == 6 && !isNumber(uncast(arguments[4]))
	switch {
	case len(arguments) < 5 || len(arguments) > 7:
		return nil, false
	case ordered:
		return composedText([]string{"SELECT ", ", ", " FROM ", " ORDER BY "},
			arguments[1], arguments[2], arguments[0], arguments[3])
	}
	return composedText([]string{"SELECT ", ", ", " FROM "}, arguments[1], arguments[2], arguments[0])
}

// composedText is the query that puts each argument after the text of glue in
// its place. With an argument the guard cannot read it returns the ones it
// can, each on its own.
func composedText(glue []string, arguments ...[]lexer.Token) ([]string, bool) {
	fragments, readable := constantTexts(arguments...)
	if !readable {
		return fragments, false
	}
	var query strings.Builder
	for index, fragment := range fragments {
		query.WriteString(glue[index])
		query.WriteString(fragment)
	}
	return []string{query.String()}, true
}

// constantTexts returns the text of each argument that is a string constant,
// and reports false when one is not.
func constantTexts(arguments ...[]lexer.Token) (texts []string, all bool) {
	all = true
	for _, argument := range arguments {
		text, ok := stringConstant(uncast(argument))
		if !ok {
			all = false
			continue
		}
		texts = append(texts, text)
	}
	return texts, all
}

// namedArgument returns the argument of the parameter name, upper case: the
// one written `name => value` or `name := value`, or else the first argument
// where that one is written by position.
func namedArgument(arguments [][]lexer.Token, name string) []lexer.Token {
	for _, argument := range arguments {
		if parameter, value, named := splitNamed(argument); named && parameter == name {
			return value
		}
	}
	if len(arguments) == 0 {
		return nil
	}
	if _, _, named := splitNamed(arguments[0]); named {
		return nil
	}
	return arguments[0]
}

// splitNamed reads an argument written `name => value` or `name := value`.
func splitNamed(argument []lexer.Token) (parameter string, value []lexer.Token, named bool) {
	if len(argument) < 3 || argument[1].End != argument[2].Start {
		return "", nil, false
	}
	arrow := argument[1].MatchOperatorValue("=") && argument[2].MatchOperatorValue(">")
	assignment := argument[1].MatchOperatorValue(":") && argument[2].MatchOperatorValue("=")
	if !arrow && !assignment {
		return "", nil, false
	}
	return replay.NormalizedIdentifier(argument[0]), argument[3:], true
}

// uncast is argument without the parentheses around it, the casts after it, as
// pg_dump writes `'...'::text` or as CAST(... AS type), and a type name before
// a constant.
func uncast(argument []lexer.Token) []lexer.Token {
	for {
		switch cast := lastCast(argument); {
		case cast > 0:
			argument = argument[:cast]
		case len(argument) > 1 && argument[0].MatchOperatorValue("(") && closingParenthesis(argument, 0) == len(argument)-1:
			argument = argument[1 : len(argument)-1]
		case castCall(argument) > 0:
			argument = argument[2:castCall(argument)]
		case len(argument) == 2 && wordAt(argument, 0) == "TEXT":
			argument = argument[1:]
		default:
			return argument
		}
	}
}

// castCall returns the index of the AS of an argument that is `CAST(value AS
// type)`, or -1.
func castCall(argument []lexer.Token) int {
	if wordAt(argument, 0) != "CAST" || len(argument) < 2 || !argument[1].MatchOperatorValue("(") ||
		closingParenthesis(argument, 1) != len(argument)-1 {
		return -1
	}
	for index := len(argument) - 2; index > 2; index-- {
		if wordAt(argument, index) == "AS" && isTypeName(argument[index+1:len(argument)-1]) {
			return index
		}
	}
	return -1
}

// lastCast returns the index of the last `::type` that ends argument, outside
// parentheses, or -1.
func lastCast(argument []lexer.Token) int {
	depth := 0
	for index := len(argument) - 1; index > 0; index-- {
		switch {
		case argument[index].MatchOperatorValue(")"):
			depth++
		case argument[index].MatchOperatorValue("("):
			depth--
		case depth == 0 && argument[index].MatchOperatorValue(":") && argument[index-1].MatchOperatorValue(":"):
			if isTypeName(argument[index+1:]) {
				return index - 1
			}
			return -1
		}
	}
	return -1
}

// isTypeName reports tokens that spell a type: words and quoted names, a
// schema's dot, a modifier in parentheses and an array's brackets.
func isTypeName(tokens []lexer.Token) bool {
	return len(tokens) > 0 && !slices.ContainsFunc(tokens, func(token lexer.Token) bool {
		return token.Type != lexer.TokenIdentifier && !quotedIdentifier(token) &&
			!slices.ContainsFunc(typeNamePunctuation, token.MatchOperatorValue)
	})
}

// typeNamePunctuation are the operators a type name can hold.
var typeNamePunctuation = []string{".", "(", ")", "[", "]", ","}

// isNumber reports an argument that is one number.
func isNumber(argument []lexer.Token) bool {
	return len(argument) == 1 && argument[0].Value != "" && strings.Trim(argument[0].Value, "0123456789") == ""
}
