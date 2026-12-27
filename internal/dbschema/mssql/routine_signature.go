package mssql

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
)

// readRoutineSignatures builds the parameter list and the return type of every
// function, from the catalog rather than from the statement text.
func (r *Reader) readRoutineSignatures(ctx context.Context) (parameters, returns map[routineKey]string, err error) {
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

	arguments := make(map[routineKey][]string)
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
		if output {
			rendered += " output"
		}
		if readOnly {
			rendered += " readonly"
		}
		arguments[key] = append(arguments[key], parameterName+" "+rendered)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}

	parameters = make(map[routineKey]string, len(arguments))
	for key, list := range arguments {
		parameters[key] = strings.Join(list, ", ")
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
