package pgaggregatesource

import (
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/tableref"
)

// quotedWords are the words quote_ident of PostgreSQL 19 puts in quotes: every
// key word that is not an unreserved one, sorted. `SFUNC = int` names the
// function int4 of pg_catalog and `SFUNC = substring` is a syntax error, where
// the same words in quotes name a function.
var quotedWords = strings.Fields(`
	all analyse analyze and any array as asc asymmetric authorization between bigint binary bit boolean both case
	cast char character check coalesce collate collation column concurrently constraint create cross
	current_catalog current_date current_role current_schema current_time current_timestamp current_user dec
	decimal default deferrable desc distinct do else end except exists extract false fetch float for foreign
	freeze from full grant greatest group grouping having ilike in initially inner inout int integer intersect
	interval into is isnull join json json_array json_arrayagg json_exists json_object json_objectagg json_query
	json_scalar json_serialize json_table json_value lateral leading least left like limit localtime
	localtimestamp merge_action national natural nchar none normalize not notnull null nullif numeric offset on
	only or order out outer overlaps overlay placing position precision primary real references returning right
	row select session_user setof similar smallint some substring symmetric system_user table tablesample then
	time timestamp to trailing treat trim true union unique user using values varchar variadic verbose when where
	window with xmlattributes xmlconcat xmlelement xmlexists xmlforest xmlnamespaces xmlparse xmlpi xmlroot
	xmlserialize xmltable
`)

// functionName is written as an HCL document spells the name of a function: in
// lower case where written has no quotes, and in quotes only where the name needs
// them. The document is read as a reference, which does not say how the name was
// quoted, so another spelling would change when the document is written again.
// Text that is not a name of one or two parts stays as it is.
func functionName(written string) string {
	tokens := lexer.Significant(written, dialectlexer.Options(platform.Postgres))
	if len(tokens) != 1 && (len(tokens) != 3 || !tokens[1].MatchOperatorValue(".")) {
		return written
	}
	parts := make([]string, 0, 2)
	for i := 0; i < len(tokens); i += 2 {
		if !isName(tokens[i]) {
			return written
		}
		parts = append(parts, namePart(storedName(tokens[i].Value)))
	}
	return strings.Join(parts, ".")
}

// namePart writes a stored name, in quotes where it needs them.
func namePart(name string) string {
	if _, quoted := slices.BinarySearch(quotedWords, name); quoted {
		return `"` + name + `"`
	}
	return tableref.CanonicalExact("", name)
}

// isName reports an identifier, in double quotes or not.
func isName(token lexer.Token) bool {
	return token.Type == lexer.TokenIdentifier || token.Type == lexer.TokenString && strings.HasPrefix(token.Value, `"`)
}
