package mssql

import (
	"context"
	"fmt"
	"iter"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/mssql/mssqlroutine"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// readFunctions reads routine signatures and options from the catalog. Bodies
// and explicit INLINE settings come from the stored definition. A routine
// whose options cannot be preserved is refused before comparison.
//
// The default of a parameter comes from the stored definition too; see
// [parameterDefaults].
func (r *Reader) readFunctions(ctx context.Context) ([]catalog.Function, error) {
	parameters, returns, err := r.readRoutineSignatures(ctx)
	if err != nil {
		return nil, err
	}

	query := `
		SELECT s.name, o.name, o.type, ISNULL(m.definition, ''),
			   ISNULL(OBJECTPROPERTY(o.object_id, 'IsEncrypted'), 0) AS encrypted,
			   CASE WHEN m.definition IS NULL THEN 1 ELSE 0 END AS hidden,
			   ISNULL(CONVERT(varchar(30), m.execute_as_principal_id), 'CALLER') AS execute_as,
			   CASE WHEN m.execute_as_principal_id > 0 THEN ISNULL(USER_NAME(m.execute_as_principal_id), '') ELSE '' END AS principal,
			   m.is_schema_bound, m.is_recompiled, m.null_on_null_input,
			   m.uses_native_compilation, ISNULL(m.inline_type, 0), ISNULL(m.is_inlineable, 0)
		FROM sys.objects AS o
		JOIN sys.schemas AS s ON s.schema_id = o.schema_id
		JOIN sys.sql_modules AS m ON m.object_id = o.object_id
		WHERE o.type IN ('FN', 'IF', 'TF', 'P') AND o.is_ms_shipped = 0
			  AND (` + schemaPredicatePlaceholder + `)
		ORDER BY s.name, o.name`
	rows, err := r.db.QueryContext(ctx, r.queryWithSchemaPredicate(query), r.schemaArgs()...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var functions []catalog.Function
	for rows.Next() {
		var row routineOptionsRow
		var schema, name, objectType, definition string
		if err := rows.Scan(&schema, &name, &objectType, &definition, &row.encrypted, &row.hidden, &row.executeAs, &row.principal,
			&row.schemaBound, &row.recompiled, &row.nullOnNullInput, &row.nativelyCompiled, &row.inlined, &row.inlineable); err != nil {
			return nil, err
		}
		word := "function"
		if isProcedureObjectType(objectType) {
			word = schemamodel.FunctionKindProcedure
		}
		row.inlineOption = routineInlineOption(definition, objectType)
		facets, err := row.facets(word, schema+"."+name)
		if err != nil {
			return nil, err
		}
		key := routineKey{schema: schema, name: name}
		functions = append(functions, catalog.Function{
			Facets:     facets,
			Name:       name,
			Kind:       routineKind(objectType),
			Schema:     r.outputSchema(schema),
			Parameters: parameterList(parameters[key], definition),
			// A procedure returns nothing, and sys.parameters reports no
			// return row for one, so asking functionReturns would produce the
			// empty string by accident rather than by decision.
			Returns:      routineReturns(objectType, returns[key], definition),
			ReturnsTable: isTableValuedObjectType(objectType),
			// The language is the engine's own. T-SQL has no LANGUAGE clause --
			// `LANGUAGE SQL` is `Incorrect syntax near 'LANGUAGE'` -- so there
			// is nothing to read, and reporting the owner's language is what
			// lets a declaration that says the same, or nothing, compare equal.
			Language: mssqlroutine.Language,
			// The security mode is read rather than assumed, because the
			// catalog carries it and a default written in here would be a
			// claim about somebody else's function. execute_as_principal_id is
			// NULL for EXECUTE AS CALLER, -2 for OWNER and the principal's id
			// for a named one, which the facets above carry. T-SQL has no
			// volatility clause; see mssqlroutine.Volatility.
			Security:   functionSecurity(row.executeAs),
			Volatility: mssqlroutine.Volatility,
			Body:       routineBody(objectType, definition),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return functions, nil
}

// routineKey identifies a routine by the pair the catalog reports, because a
// name alone is not unique across schemas.
type routineKey struct{ schema, name string }

// T-SQL strings, quoted names and comments can all contain AS or a
// delimiter. Match tokens and cut the original bytes at their offsets.
// Some Unicode identifiers change byte length when folded.
func functionBody(definition string) string {
	return moduleBody(definition, true)
}

func procedureBody(definition string) string {
	return moduleBody(definition, false)
}

// A function can omit AS before BEGIN or RETURN. Skip the AS of EXEC AS
// and of a parameter declaration, even with intervening comments.
func moduleBody(definition string, function bool) string {
	ready := !function
	var before, prev lexer.Token
	for token := range headerTokens(definition) {
		variable := prev.MatchOperatorValue("@")
		switch {
		case !ready:
			ready = !variable && token.MatchIdentifierValue("RETURNS")
		case variable:
		case token.MatchIdentifierValue("AS"):
			if !prev.MatchIdentifierValue("EXECUTE") && !prev.MatchIdentifierValue("EXEC") &&
				!before.MatchOperatorValue("@") && !strings.HasPrefix(prev.Value, "@") {
				return trimModuleBody(definition[token.End:])
			}
		case function && (token.MatchIdentifierValue("BEGIN") || token.MatchIdentifierValue("RETURN")):
			return trimModuleBody(definition[token.Start:])
		}
		before, prev = prev, token
	}
	return strings.TrimSpace(definition)
}

func trimModuleBody(text string) string {
	return strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(text), ";"))
}

// headerTokens yields significant tokens outside parentheses. Leaving the
// closing parenthesis in the stream separates adjacent header clauses.
func headerTokens(text string) iter.Seq[lexer.Token] {
	return func(yield func(lexer.Token) bool) {
		scan := lexer.NewLexerWithOptions(text, dialectlexer.Options(platform.SQLServer))
		depth := 0
		for tok := scan.NextToken(); tok.Type != lexer.TokenEOF; tok = scan.NextToken() {
			switch {
			case tok.Type == lexer.TokenComment || tok.Type == lexer.TokenWhitespace:
				continue
			case tok.MatchOperatorValue("("):
				depth++
			case tok.MatchOperatorValue(")") && depth > 0:
				depth--
			}
			if depth == 0 && !yield(tok) {
				return
			}
		}
	}
}

// routineOptionsRow is what sys.sql_modules reports of a routine's header.
// sys.sql_modules holds no definition of a routine created WITH ENCRYPTION, nor
// of one the connection lacks VIEW DEFINITION on, which it may still execute;
// OBJECTPROPERTY's IsEncrypted tells the two apart, as the view reader does.
type routineOptionsRow struct {
	encrypted, hidden       int
	executeAs, principal    string
	schemaBound, recompiled bool
	nullOnNullInput         bool
	nativelyCompiled        bool
	inlined, inlineable     bool
	inlineOption            string
}

// facets returns the SQL Server owner's routine options facet of a routine,
// and none for one whose header states no option the facet holds. Measured on
// SQL Server 2025 RTM-CU9, execute_as_principal_id is the principal's own id
// for EXECUTE AS 'name', and for EXECUTE AS SELF the id of the principal that
// created the routine, which is reported by that name; is_schema_bound,
// is_recompiled and null_on_null_input report SCHEMABINDING, RECOMPILE and
// RETURNS NULL ON NULL INPUT.
//
// An option the facet cannot hold is refused by name rather than read as
// absent, since a routine read without it would be replaced without it:
// ENCRYPTION, which leaves sys.sql_modules no definition, NATIVE_COMPILATION,
// and an explicit INLINE setting. The definition names INLINE even when
// the function cannot be inlined and the catalog flags are both zero. A routine that runs as a principal the read cannot name is refused
// too, since reporting it as one that runs as its owner would hide a
// principal change.
func (row routineOptionsRow) facets(kind, routine string) (schemaext.Facets, error) {
	refuse := func(option, why string) error {
		return fmt.Errorf("%w: sqlserver %s %s is created WITH %s, %s; Ptah can neither compare nor replace it",
			ptaherr.ErrUnsupportedFeature, kind, routine, option, why)
	}
	switch {
	case row.encrypted == 1:
		return schemaext.Facets{}, refuse("ENCRYPTION", "and sys.sql_modules holds no definition of it")
	case row.hidden == 1:
		return schemaext.Facets{}, fmt.Errorf("%w: sqlserver %s %s: the connection lacks VIEW DEFINITION on it, so the server "+
			"answers no definition of it; grant VIEW DEFINITION on it to read the schema", ptaherr.ErrUnsupportedFeature, kind, routine)
	case row.nativelyCompiled:
		return schemaext.Facets{}, refuse("NATIVE_COMPILATION", "which Ptah cannot write")
	case row.inlineOption != "":
		return schemaext.Facets{}, refuse(row.inlineOption, "which Ptah cannot write")
	case row.inlineable && !row.inlined:
		return schemaext.Facets{}, refuse("INLINE = OFF", "which Ptah cannot write")
	}
	options := mssqlschema.RoutineOptions{SchemaBinding: row.schemaBound, Recompile: row.recompiled, ReturnsNullOnNullInput: row.nullOnNullInput}
	if row.executeAs != "CALLER" && row.executeAs != "-2" {
		if strings.TrimSpace(row.principal) == "" {
			return schemaext.Facets{}, fmt.Errorf("routine %q runs as principal id %s, which USER_NAME does not name", routine, row.executeAs)
		}
		options.Principal = row.principal
	}
	if options.IsZero() {
		return schemaext.Facets{}, nil
	}
	return mssqlschema.WithObservedRoutineOptions(schemaext.Facets{}, options)
}

// functionSecurity spells the principal a function runs as.
//
// T-SQL writes it `WITH EXECUTE AS OWNER` or `EXECUTE AS CALLER`, and the
// catalog reports the first as a principal id and the second as NULL. CALLER is
// the default and is what the shared declaration calls INVOKER.
func functionSecurity(executeAs string) string {
	if executeAs == "CALLER" {
		return "INVOKER"
	}
	return "DEFINER"
}

// routineReturns spells what a routine gives back. The result of a
// multi-statement table-valued function is a variable with columns of its own,
// `@r TABLE (x int)`, which the body fills, and only the definition states it:
// read as `table`, the function has no variable to insert into.
func routineReturns(objectType, scalarType, definition string) string {
	if strings.EqualFold(strings.TrimSpace(objectType), "TF") {
		return resultTable(definition)
	}
	return procedureAwareReturns(objectType, scalarType)
}

// functionReturns spells what a function gives back.
//
// A scalar function has a row in sys.parameters at ordinal zero carrying its
// return type. A table-valued one has no such row at all -- the catalog
// describes its result as a table shape elsewhere -- so the type comes from
// sys.objects.type instead: IF is an inline table-valued function and TF a
// multi-statement one, whose result [routineReturns] reads whole.
//
// The word is lower case because that is the spelling the declaration
// canonicalizes to, and the comparison is exact. A reader returning TABLE where
// the declaration holds table reports a difference on every run, which is the
// same non-convergence the key exists to prevent.
func functionReturns(objectType, scalarType string) string {
	if isTableValuedObjectType(objectType) {
		return "table"
	}
	return scalarType
}

// isTableValuedObjectType reports whether sys.objects.type names a
// table-valued function: IF, an inline one, or TF, a multi-statement one. It
// decides both the return type the read spells and
// [catalog.Function.ReturnsTable], so the two cannot disagree about a
// function.
func isTableValuedObjectType(objectType string) bool {
	switch strings.ToUpper(strings.TrimSpace(objectType)) {
	case "IF", "TF":
		return true
	default:
		return false
	}
}

// isProcedureObjectType reports whether sys.objects.type names a stored
// procedure. The column is char(2), so the value arrives padded.
func isProcedureObjectType(objectType string) bool {
	return strings.EqualFold(strings.TrimSpace(objectType), "P")
}

// routineKind spells the kind the schema model uses. Empty means function,
// which is what every description written before procedures existed meant.
func routineKind(objectType string) string {
	if isProcedureObjectType(objectType) {
		return schemamodel.FunctionKindProcedure
	}
	return ""
}

// procedureAwareReturns answers the empty string for a procedure rather than
// letting functionReturns arrive there through a missing catalog row.
func procedureAwareReturns(objectType, scalarType string) string {
	if isProcedureObjectType(objectType) {
		return ""
	}
	return functionReturns(objectType, scalarType)
}

// routineBody extracts the body from the statement text sys.sql_modules keeps.
func routineBody(objectType, definition string) string {
	if isProcedureObjectType(objectType) {
		return procedureBody(definition)
	}
	return functionBody(definition)
}

// routineInlineOption reads an explicit INLINE setting from the stored header.
// Catalog inlineability flags do not distinguish an explicit OFF setting on a
// function that cannot be inlined from the same function without that setting.
func routineInlineOption(definition, objectType string) string {
	body := routineBody(objectType, definition)
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(definition), ";"))
	header, found := strings.CutSuffix(trimmed, body)
	if !found || header == "" {
		return ""
	}
	optionStart := false
	var words []string
	for tok := range headerTokens(header) {
		if len(words) > 0 {
			words = append(words, strings.ToUpper(tok.Value))
			if len(words) == 3 {
				return strings.Join(words, " ")
			}
		} else if optionStart && tok.MatchIdentifierValue("INLINE") {
			words = append(words, "INLINE")
		}
		optionStart = tok.MatchIdentifierValue("WITH") || tok.MatchOperatorValue(",")
	}
	if len(words) > 0 {
		return "INLINE"
	}
	return ""
}
