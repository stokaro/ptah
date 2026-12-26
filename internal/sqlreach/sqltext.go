package sqlreach

import (
	"slices"

	"ptah.run/internal/lexer"
	"ptah.run/internal/reachext"
)

// sqlTextFunctions are the functions that run SQL they are handed as text:
// the query of the XML and text search functions of the server, and the
// queries and clauses of the tablefunc and xml2 extensions, which put their
// arguments into a query of their own. Measured on PostgreSQL 16.16, each of
// these but query_to_xmlschema, which only plans its query, ran a call the
// text held; `query_to_xml('select pg_terminate_backend(1)', ...)`
// terminates a backend.
var sqlTextFunctions = []string{
	"CONNECTBY", "CROSSTAB", "CROSSTAB2", "CROSSTAB3", "CROSSTAB4",
	"QUERY_TO_XML", "QUERY_TO_XMLSCHEMA", "QUERY_TO_XML_AND_XMLSCHEMA",
	"TS_REWRITE", "TS_STAT", "XPATH_TABLE",
}

// RunsSQLText reports whether the function name, upper case and unqualified,
// runs SQL that it is handed as text. A scan that judges what a statement
// calls has to judge that text too: the call inside it is one string to a
// reader of the statement's own tokens.
func RunsSQLText(name string) bool {
	return slices.Contains(sqlTextFunctions, name)
}

// sqlTextArguments marks the tokens that stand in the parentheses of a call of
// a function that runs SQL text ([RunsSQLText]), so a scan reads each string
// among them as code.
func sqlTextArguments(tokens []lexer.Token) []bool {
	inside := make([]bool, len(tokens))
	for index := 0; index+1 < len(tokens); index++ {
		if !tokens[index+1].MatchOperatorValue("(") {
			continue
		}
		name, ok := reachext.CallableName(tokens[index])
		if !ok || !RunsSQLText(name) {
			continue
		}
		depth := 0
		for at := index + 1; at < len(tokens); at++ {
			switch {
			case tokens[at].MatchOperatorValue("("):
				depth++
			case tokens[at].MatchOperatorValue(")"):
				depth--
			}
			if depth == 0 {
				break
			}
			inside[at] = true
		}
	}
	return inside
}
