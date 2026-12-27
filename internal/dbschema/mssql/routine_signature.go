package mssql

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
)

// routineParameter is one parameter of a routine as the catalog reports it.
type routineParameter struct {
	name, typeName string
	// modifiers are the words behind the type and the default, output and
	// readonly.
	modifiers string
}

// parameterList is the parameters of a routine as a declaration writes them.
// definition is the statement text of the routine, which alone states a
// default: sys.parameters holds one for a CLR routine only.
func parameterList(parameters []routineParameter, definition string) string {
	defaults := parameterDefaults(definition)
	list := make([]string, len(parameters))
	for i, parameter := range parameters {
		list[i] = parameter.name + " " + parameter.typeName
		if value, stated := defaults[strings.ToLower(parameter.name)]; stated {
			list[i] += " = " + value
		}
		list[i] += parameter.modifiers
	}
	return strings.Join(list, ", ")
}

// readRoutineSignatures builds the parameters and the return type of every
// function, from the catalog rather than from the statement text.
func (r *Reader) readRoutineSignatures(ctx context.Context) (parameters map[routineKey][]routineParameter, returns map[routineKey]string, err error) {
	query := `
		SELECT s.name, o.name, p.parameter_id, ISNULL(p.name, ''), t.name,
			   p.max_length, p.precision, p.scale,
			   CASE WHEN t.is_user_defined = 1 THEN ts.name ELSE '' END,
			   p.is_output, p.is_readonly, p.is_cursor_ref
		FROM sys.objects AS o
		JOIN sys.schemas AS s ON s.schema_id = o.schema_id
		JOIN sys.parameters AS p ON p.object_id = o.object_id
		JOIN sys.types AS t ON t.user_type_id = p.user_type_id
		JOIN sys.schemas AS ts ON ts.schema_id = t.schema_id
		WHERE o.type IN ('FN', 'IF', 'TF', 'P') AND o.is_ms_shipped = 0
			  AND (` + schemaPredicatePlaceholder + `)
		ORDER BY s.name, o.name, p.parameter_id`
	rows, err := r.db.QueryContext(ctx, r.queryWithSchemaPredicate(query), r.schemaArgs()...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	parameters = make(map[routineKey][]routineParameter)
	returns = make(map[routineKey]string)
	for rows.Next() {
		var schema, name, parameterName, typeName, typeSchema string
		var parameterID int
		var maxLength, precision, scale int
		var output, readOnly, cursor bool
		if err := rows.Scan(&schema, &name, &parameterID, &parameterName, &typeName,
			&maxLength, &precision, &scale, &typeSchema, &output, &readOnly, &cursor); err != nil {
			return nil, nil, err
		}
		key := routineKey{schema: schema, name: name}
		rendered := routineTypeName(typeName, maxLength, precision, scale)
		switch {
		case cursor:
			// The catalog gives a CURSOR VARYING parameter the type int.
			rendered = "cursor varying"
		case typeSchema != "":
			rendered = sqlident.QualifiedIdent(platform.SQLServer, typeSchema, typeName)
		}
		// Ordinal zero is the return value, and it carries no name.
		if parameterID == 0 {
			returns[key] = rendered
			continue
		}
		var modifiers string
		if output {
			modifiers += " output"
		}
		if readOnly {
			modifiers += " readonly"
		}
		parameters[key] = append(parameters[key], routineParameter{name: parameterName, typeName: rendered, modifiers: modifiers})
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return parameters, returns, nil
}

// routineTypeName spells a parameter's type the way a declaration writes it.
//
// The catalog reports the base type name beside its facets, so the length and
// the precision have to be put back. max_length is in BYTES, which is why an
// nvarchar's length is halved: `nvarchar(50)` is stored as max_length 100, and
// rendering it as nvarchar(100) would compare unequal to the declaration that
// created it. A max_length of -1 is the MAX form. A type of fractional seconds
// keeps a precision that is not the default, as a column's does.
func routineTypeName(typeName string, maxLength, precision, scale int) string {
	switch strings.ToLower(typeName) {
	case "varchar", "char", "varbinary", "binary":
		if maxLength < 0 {
			return typeName + "(max)"
		}
		return fmt.Sprintf("%s(%d)", typeName, maxLength)
	case "nvarchar", "nchar":
		if maxLength < 0 {
			return typeName + "(max)"
		}
		return fmt.Sprintf("%s(%d)", typeName, maxLength/2)
	case "decimal", "numeric":
		return fmt.Sprintf("%s(%d,%d)", typeName, precision, scale)
	default:
		if keepsFractionalSeconds(typeName) && scale != defaultFractionalSeconds {
			return fmt.Sprintf("%s(%d)", typeName, scale)
		}
		return typeName
	}
}

// resultTable is what a multi-statement table-valued function returns, the text
// between RETURNS and the options or the AS that follow: `@r TABLE (x int)`. It
// is read as T-SQL tokens, so a word in a comment, a string or a quoted name of
// the header is not taken for one of those.
func resultTable(definition string) string {
	scanner := lexer.NewLexerWithOptions(definition, dialectlexer.Options(platform.SQLServer))
	depth, start := 0, -1
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth != 0:
		case start < 0 && token.MatchIdentifierValue("RETURNS"):
			start = token.End
		case start >= 0 && (token.MatchIdentifierValue("WITH") || token.MatchIdentifierValue("AS") || token.MatchIdentifierValue("BEGIN")):
			return strings.TrimSpace(definition[start:token.Start])
		}
	}
	return "table"
}

// headerEnds are the words that end a parameter list written without
// parentheses, and headerModifiers the ones behind a parameter's default.
var (
	headerEnds      = []string{"AS", "WITH", "FOR", "RETURNS"}
	headerModifiers = []string{"OUTPUT", "OUT", "READONLY"}
)

// parameterDefaults is the default each parameter of a routine states in the
// routine's definition, as written there, by the parameter's name in lower
// case. A default is a constant, NULL or a bare word.
func parameterDefaults(definition string) map[string]string {
	defaults := make(map[string]string)
	for _, parameter := range headerParameters(significantTokens(definition)) {
		at := slices.IndexFunc(parameter, func(token lexer.Token) bool { return token.MatchOperatorValue("=") })
		if at < 0 {
			continue
		}
		value := parameter[at+1:]
		if end := slices.IndexFunc(value, func(token lexer.Token) bool { return matchesWord(token, headerModifiers) }); end >= 0 {
			value = value[:end]
		}
		if len(value) > 0 {
			defaults[strings.ToLower(definition[parameter[0].Start:parameter[nameTokens(parameter)-1].End])] = definition[value[0].Start:value[len(value)-1].End]
		}
	}
	return defaults
}

// headerParameters are the parameters of a routine's header, each as its
// tokens. The list may stand in parentheses, which a function needs, and ends
// before the options, the result or the AS in front of the body. The AS a
// procedure may write between a name and its type is not that one.
func headerParameters(tokens []lexer.Token) [][]lexer.Token {
	start := slices.IndexFunc(tokens, func(token lexer.Token) bool {
		return strings.HasPrefix(token.Value, "@") || matchesWord(token, headerEnds)
	})
	if start < 0 || matchesWord(tokens[start], headerEnds) {
		return nil
	}
	var parameters [][]lexer.Token
	depth := 0
	for i := start; i < len(tokens); i++ {
		token := tokens[i]
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")") && depth > 0:
			depth--
		case depth > 0:
		case token.MatchOperatorValue(","):
			parameters = append(parameters, tokens[start:i])
			start = i + 1
		case token.MatchIdentifierValue("AS") && i-start == nameTokens(tokens[start:]):
		case token.MatchOperatorValue(")"), matchesWord(token, headerEnds):
			return append(parameters, tokens[start:i])
		}
	}
	return append(parameters, tokens[start:])
}

// nameTokens is how many tokens spell the name parameter starts with.
func nameTokens(parameter []lexer.Token) int {
	if parameter[0].Value == "@" && len(parameter) > 1 {
		return 2
	}
	return 1
}

func matchesWord(token lexer.Token, words []string) bool {
	return slices.ContainsFunc(words, token.MatchIdentifierValue)
}

// significantTokens are the T-SQL tokens of text without white space and
// comments.
func significantTokens(text string) []lexer.Token {
	var tokens []lexer.Token
	scanner := lexer.NewLexerWithOptions(text, dialectlexer.Options(platform.SQLServer))
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	return tokens
}
